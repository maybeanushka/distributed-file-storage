from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import hashlib
import hmac
import json
import logging
import os
import re
import tempfile
import time
import uuid
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse, Response
from starlette.concurrency import run_in_threadpool
from starlette.types import ASGIApp, Message, Receive, Scope, Send

SERVICE_NAME = "storage-node"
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
_current_request_id: ContextVar[Optional[str]] = ContextVar("dfs_node_request_id", default=None)
_configured_secret_for_redaction: Optional[str] = None


def _sanitize_request_id(raw: Optional[str]) -> str:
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
def request_id_scope(request_id: Optional[str] = None):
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


def _configure_logger(service_name: str) -> logging.Logger:
    log = logging.getLogger(service_name)
    raw_level = os.getenv("LOG_LEVEL", "INFO").strip().upper()
    level = getattr(logging, raw_level, logging.INFO)
    log.setLevel(level)
    log.filters = [f for f in log.filters if not getattr(f, "_dfs_request_id_filter", False)]
    rid_filter = _RequestIdFilter()
    rid_filter._dfs_request_id_filter = True  # type: ignore[attr-defined]
    log.addFilter(rid_filter)
    if not any(getattr(h, "_dfs_json_handler", False) for h in log.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter(service_name))
        handler._dfs_json_handler = True  # type: ignore[attr-defined]
        log.addHandler(handler)
    return log


logger = _configure_logger(SERVICE_NAME)


def log_event(
    level: int,
    event: str,
    message: str,
    *,
    exc_info: bool = False,
    **fields,
) -> None:
    extra = {"event": event, "service": SERVICE_NAME, **fields}
    if not extra.get("request_id"):
        rid = _current_request_id.get()
        if rid:
            extra["request_id"] = rid
    logger.log(
        level,
        message,
        extra=extra,
        exc_info=exc_info,
    )


class RequestContextMiddleware:
    """Validate/generate X-Request-ID and attach it to logs and response headers."""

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

DEFAULT_NODE_ID = "node-1"
DEFAULT_CHUNK_DIR = Path(__file__).resolve().parent / "chunks"
DEFAULT_MAX_CHUNK_BYTES = 2 * 1024 * 1024  # 2 MiB
MULTIPART_OVERHEAD_BYTES = 64 * 1024  # 64 KiB allowance for multipart framing
MAX_CHUNK_ID_LENGTH = 128
READ_BLOCK_SIZE = 64 * 1024
REPLACE_MAX_ATTEMPTS = 5
REPLACE_BASE_DELAY_SECONDS = 0.05
INTERNAL_AUTH_HEADER = "X-Internal-Token"

CHUNK_ID_PATTERN = re.compile(r"[a-fA-F0-9_-]+")
CHECKSUM_PATTERN = re.compile(r"[a-fA-F0-9]{64}")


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


def _parse_internal_auth_config() -> tuple[bool, Optional[str]]:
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


def _check_internal_token(
    provided: Optional[str],
    expected: Optional[str],
    required: bool,
    *,
    node_id: Optional[str] = None,
    path: Optional[str] = None,
) -> Optional[JSONResponse]:
    """Validate X-Internal-Token using constant-time comparison."""
    if not required and expected is None:
        return None
    if expected is None:
        log_event(
            logging.ERROR,
            "auth_rejected",
            "Internal authentication is not configured",
            node_id=node_id,
            path=path,
            status_code=503,
            outcome="failure",
            error_category="auth_unconfigured",
        )
        return JSONResponse(
            status_code=503,
            content={"detail": "Internal authentication is not configured"},
        )
    if provided is None or not provided:
        log_event(
            logging.WARNING,
            "auth_rejected",
            "Missing internal authentication token",
            node_id=node_id,
            path=path,
            status_code=401,
            outcome="rejected",
            error_category="missing_token",
        )
        return JSONResponse(
            status_code=401,
            content={"detail": "Missing internal authentication token"},
            headers={"WWW-Authenticate": INTERNAL_AUTH_HEADER},
        )
    if not hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
        log_event(
            logging.WARNING,
            "auth_rejected",
            "Invalid internal authentication token",
            node_id=node_id,
            path=path,
            status_code=403,
            outcome="rejected",
            error_category="invalid_token",
        )
        return JSONResponse(
            status_code=403,
            content={"detail": "Invalid internal authentication token"},
        )
    return None


def verify_internal_token(request: Request) -> None:
    provided = request.headers.get(INTERNAL_AUTH_HEADER)
    error_response = _check_internal_token(
        provided=provided,
        expected=request.app.state.internal_api_token,
        required=request.app.state.internal_auth_required,
        node_id=request.app.state.node_id,
        path=request.url.path,
    )
    if error_response is not None:
        if error_response.status_code == 401:
            raise HTTPException(
                status_code=401,
                detail="Missing internal authentication token",
                headers={"WWW-Authenticate": INTERNAL_AUTH_HEADER},
            )
        if error_response.status_code == 403:
            raise HTTPException(
                status_code=403,
                detail="Invalid internal authentication token",
            )
        raise HTTPException(
            status_code=503,
            detail="Internal authentication is not configured",
        )


class _RequestBodyTooLarge(Exception):
    pass


class ChunkRequestSizeLimitMiddleware:
    """Enforce upload request size limit before/during multipart buffering."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or scope["method"] != "POST"
            or scope["path"].rstrip("/") != "/chunks"
        ):
            await self.app(scope, receive, send)
            return

        app_state = scope["app"].state
        auth_header_name = INTERNAL_AUTH_HEADER.lower().encode("ascii")
        provided_token = None
        for name, value in scope.get("headers", ()):
            if name == auth_header_name:
                try:
                    provided_token = value.decode("utf-8")
                except UnicodeDecodeError:
                    provided_token = None
                break
        auth_error = _check_internal_token(
            provided=provided_token,
            expected=app_state.internal_api_token,
            required=app_state.internal_auth_required,
            node_id=app_state.node_id,
            path=scope["path"],
        )
        if auth_error is not None:
            await auth_error(scope, receive, send)
            return

        max_request_bytes = app_state.max_chunk_bytes + MULTIPART_OVERHEAD_BYTES

        content_length = None
        for name, value in scope.get("headers", ()):
            if name == b"content-length":
                try:
                    content_length = int(value.decode("ascii"))
                except (UnicodeDecodeError, ValueError):
                    response = JSONResponse(
                        status_code=400,
                        content={"detail": "Invalid Content-Length header"},
                    )
                    await response(scope, receive, send)
                    return
                if content_length < 0:
                    response = JSONResponse(
                        status_code=400,
                        content={"detail": "Invalid Content-Length header"},
                    )
                    await response(scope, receive, send)
                    return
                break

        if content_length is not None and content_length > max_request_bytes:
            response = JSONResponse(
                status_code=413,
                content={"detail": "Chunk request exceeds maximum allowed size"},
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
                    raise _RequestBodyTooLarge()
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
        except _RequestBodyTooLarge:
            pass

        if exceeded and not response_started:
            response = JSONResponse(
                status_code=413,
                content={"detail": "Chunk request exceeds maximum allowed size"},
            )
            await response(scope, receive, send)


def _parse_max_chunk_bytes() -> int:
    raw = os.getenv("MAX_CHUNK_BYTES", str(DEFAULT_MAX_CHUNK_BYTES))
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError("MAX_CHUNK_BYTES must be a positive integer") from exc
    if value <= 0:
        raise RuntimeError("MAX_CHUNK_BYTES must be a positive integer")
    return value


def _parse_node_id() -> str:
    value = os.getenv("NODE_ID", DEFAULT_NODE_ID).strip()
    if not value:
        raise RuntimeError("NODE_ID must not be empty")
    return value


def get_chunk_dir() -> Path:
    configured = os.getenv("CHUNK_DIR")
    return Path(configured) if configured else DEFAULT_CHUNK_DIR


def resolve_chunk_path(chunk_dir: Path, chunk_id: str) -> Path:
    if (
        not chunk_id
        or len(chunk_id) > MAX_CHUNK_ID_LENGTH
        or not CHUNK_ID_PATTERN.fullmatch(chunk_id)
    ):
        raise HTTPException(status_code=400, detail="Invalid chunk ID")

    resolved_dir = chunk_dir.resolve()
    lexical_target = resolved_dir / chunk_id

    if lexical_target.parent != resolved_dir:
        raise HTTPException(status_code=400, detail="Invalid chunk ID")

    if lexical_target.is_symlink():
        raise HTTPException(status_code=400, detail="Invalid chunk ID")

    if lexical_target.resolve().parent != resolved_dir:
        raise HTTPException(status_code=400, detail="Invalid chunk ID")

    return lexical_target


def validate_expected_checksum(expected_checksum: Optional[str]) -> Optional[str]:
    if expected_checksum is None:
        return None
    if not CHECKSUM_PATTERN.fullmatch(expected_checksum):
        raise HTTPException(
            status_code=400,
            detail="Invalid expected_checksum (must be 64 hex characters)",
        )
    return expected_checksum.lower()


def replace_with_retry(src: Path, dst: Path) -> None:
    """Atomically replace dst with src, with bounded retry for Windows locks."""
    for attempt in range(REPLACE_MAX_ATTEMPTS):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt == REPLACE_MAX_ATTEMPTS - 1:
                raise
            time.sleep(REPLACE_BASE_DELAY_SECONDS * (attempt + 1))


_initial_node_id = _parse_node_id()
_auth_required, _auth_token = _parse_internal_auth_config()
_configured_secret_for_redaction = _auth_token
app = FastAPI(title=f"Distributed Storage Node ({_initial_node_id})")
app.state.node_id = _initial_node_id
app.state.max_chunk_bytes = _parse_max_chunk_bytes()
app.state.internal_auth_required = _auth_required
app.state.internal_api_token = _auth_token
app.add_middleware(ChunkRequestSizeLimitMiddleware)
# Registered last so it runs outermost and assigns/echoes X-Request-ID even on
# auth or size-limit rejections.
app.add_middleware(RequestContextMiddleware)


@app.get("/")
def root():
    return {"message": "Storage node is running", "node_id": app.state.node_id}


def _evaluate_storage_node_readiness(chunk_dir: Path) -> tuple[bool, dict[str, str], Optional[str]]:
    """Check storage directory accessibility and auth config without touching chunk data."""
    checks = {"storage": "ok", "auth": "ok"}
    error_category: Optional[str] = None

    # Validate internal auth configuration (without exposing token values).
    auth_required = bool(getattr(app.state, "internal_auth_required", False))
    auth_token = getattr(app.state, "internal_api_token", None)
    if auth_token is not None and (not isinstance(auth_token, str) or not auth_token.strip()):
        checks["auth"] = "invalid"
        error_category = "auth_invalid"
    elif auth_required and auth_token is None:
        checks["auth"] = "invalid"
        error_category = "auth_unconfigured"

    # Check chunk_dir exists, is readable, and allows creating/removing a hidden temp probe.
    probe_path: Optional[Path] = None
    try:
        if not chunk_dir.exists() or not chunk_dir.is_dir():
            checks["storage"] = "unavailable"
            error_category = error_category or "storage_missing"
        else:
            with os.scandir(chunk_dir):
                pass
            fd, probe_name = tempfile.mkstemp(
                dir=chunk_dir,
                prefix=".health_probe.",
                suffix=".tmp",
            )
            probe_path = Path(probe_name)
            os.close(fd)
    except OSError:
        checks["storage"] = "unavailable"
        error_category = error_category or "storage_unavailable"
    finally:
        if probe_path is not None:
            try:
                probe_path.unlink(missing_ok=True)
            except OSError:
                checks["storage"] = "unavailable"
                error_category = error_category or "storage_unavailable"

    is_ready = checks["storage"] == "ok" and checks["auth"] == "ok"
    return is_ready, checks, error_category


@app.get("/health/live")
def health_live():
    return {
        "service": SERVICE_NAME,
        "node_id": app.state.node_id,
        "status": "alive",
    }


@app.get("/health/ready")
def health_ready(chunk_dir: Path = Depends(get_chunk_dir)):
    is_ready, checks, error_category = _evaluate_storage_node_readiness(chunk_dir)
    if not is_ready:
        log_event(
            logging.WARNING,
            "readiness_check_failed",
            "Storage node readiness check failed",
            node_id=app.state.node_id,
            outcome="not_ready",
            error_category=error_category or "not_ready",
            status_code=503,
            fields={"checks": checks},
        )
        return JSONResponse(
            status_code=503,
            content={
                "service": SERVICE_NAME,
                "node_id": app.state.node_id,
                "status": "not_ready",
                "checks": checks,
            },
        )

    return {
        "service": SERVICE_NAME,
        "node_id": app.state.node_id,
        "status": "ready",
        "checks": checks,
    }


@app.get("/health")
def health(chunk_dir: Path = Depends(get_chunk_dir)):
    is_ready, checks, error_category = _evaluate_storage_node_readiness(chunk_dir)
    if not is_ready:
        log_event(
            logging.WARNING,
            "readiness_check_failed",
            "Storage node health check failed",
            node_id=app.state.node_id,
            outcome="not_ready",
            error_category=error_category or "not_ready",
            status_code=503,
            fields={"checks": checks},
        )
        detail = (
            "Internal authentication configuration is invalid"
            if checks["auth"] != "ok"
            else "Storage chunk directory is unavailable or not writable"
        )
        raise HTTPException(status_code=503, detail=detail)

    return {"status": "healthy", "node_id": app.state.node_id}


@app.get("/chunks", dependencies=[Depends(verify_internal_token)])
def list_chunks(chunk_dir: Path = Depends(get_chunk_dir)):
    """List valid stored chunk files with size and mtime for orphan inspection."""
    started = time.perf_counter()
    node_id = app.state.node_id
    if not chunk_dir.exists():
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.INFO,
            "chunk_inventory_completed",
            "Chunk inventory returned empty list",
            node_id=node_id,
            duration_ms=duration_ms,
            outcome="success",
            fields={"count": 0},
        )
        return {"node_id": node_id, "chunks": []}

    chunks = []
    try:
        entries = list(os.scandir(chunk_dir))
    except OSError as exc:
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.ERROR,
            "chunk_inventory_failed",
            "Storage chunk directory unavailable during inventory",
            node_id=node_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="storage_io_error",
            exc_info=True,
        )
        raise HTTPException(
            status_code=503,
            detail="Storage chunk directory is unavailable",
        ) from exc

    for entry in entries:
        name = entry.name
        if (
            len(name) > MAX_CHUNK_ID_LENGTH
            or not CHUNK_ID_PATTERN.fullmatch(name)
        ):
            continue
        try:
            if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                continue
            stat_result = entry.stat(follow_symlinks=False)
        except OSError:
            continue

        chunks.append({
            "chunk_id": name,
            "size": stat_result.st_size,
            "mtime": stat_result.st_mtime,
        })

    duration_ms = round((time.perf_counter() - started) * 1000, 2)
    log_event(
        logging.INFO,
        "chunk_inventory_completed",
        "Chunk inventory completed",
        node_id=node_id,
        duration_ms=duration_ms,
        outcome="success",
        fields={"count": len(chunks)},
    )
    return {"node_id": node_id, "chunks": chunks}


@app.post("/chunks", dependencies=[Depends(verify_internal_token)])
async def store_chunk(
    request: Request,
    chunk_id: str = Form(...),
    file: UploadFile = File(...),
    expected_checksum: Optional[str] = Form(default=None),
    chunk_dir: Path = Depends(get_chunk_dir),
):
    started = time.perf_counter()
    node_id = request.app.state.node_id
    safe_chunk_id = chunk_id if CHUNK_ID_PATTERN.fullmatch(chunk_id) and len(chunk_id) <= MAX_CHUNK_ID_LENGTH else None

    try:
        target_path = resolve_chunk_path(chunk_dir, chunk_id)
        normalized_expected = validate_expected_checksum(expected_checksum)
    except HTTPException as exc:
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.WARNING,
            "chunk_upload_failed",
            "Chunk upload validation failed",
            node_id=node_id,
            chunk_id=safe_chunk_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="validation_error",
            status_code=exc.status_code,
        )
        raise

    max_chunk_bytes: int = request.app.state.max_chunk_bytes

    chunk_dir.mkdir(parents=True, exist_ok=True)

    tmp_fd, tmp_name = tempfile.mkstemp(
        dir=chunk_dir,
        prefix=f".{chunk_id}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    hasher = hashlib.sha256()
    total_bytes = 0
    replaced = False

    try:
        with os.fdopen(tmp_fd, "wb") as tmp_file:
            while True:
                block = await file.read(READ_BLOCK_SIZE)
                if not block:
                    break

                total_bytes += len(block)
                if total_bytes > max_chunk_bytes:
                    duration_ms = round((time.perf_counter() - started) * 1000, 2)
                    log_event(
                        logging.WARNING,
                        "chunk_upload_failed",
                        "Chunk exceeds maximum allowed size",
                        node_id=node_id,
                        chunk_id=chunk_id,
                        duration_ms=duration_ms,
                        outcome="failure",
                        error_category="payload_too_large",
                        status_code=413,
                    )
                    raise HTTPException(
                        status_code=413,
                        detail=f"Chunk exceeds maximum size of {max_chunk_bytes} bytes",
                    )

                hasher.update(block)
                await run_in_threadpool(tmp_file.write, block)

            await run_in_threadpool(tmp_file.flush)
            await run_in_threadpool(os.fsync, tmp_file.fileno())

        actual_checksum = hasher.hexdigest()

        if normalized_expected is not None and not hmac.compare_digest(
            actual_checksum, normalized_expected
        ):
            duration_ms = round((time.perf_counter() - started) * 1000, 2)
            log_event(
                logging.WARNING,
                "chunk_upload_failed",
                "Chunk checksum mismatch",
                node_id=node_id,
                chunk_id=chunk_id,
                duration_ms=duration_ms,
                outcome="failure",
                error_category="checksum_mismatch",
                status_code=400,
            )
            raise HTTPException(
                status_code=400,
                detail="Chunk checksum does not match expected_checksum",
            )

        try:
            await run_in_threadpool(replace_with_retry, tmp_path, target_path)
            replaced = True
        except PermissionError as exc:
            duration_ms = round((time.perf_counter() - started) * 1000, 2)
            log_event(
                logging.ERROR,
                "chunk_upload_failed",
                "Chunk file temporarily locked during atomic replace",
                node_id=node_id,
                chunk_id=chunk_id,
                duration_ms=duration_ms,
                outcome="failure",
                error_category="file_locked",
                status_code=503,
            )
            raise HTTPException(
                status_code=503,
                detail="Chunk file is temporarily locked; retry the upload",
            ) from exc

        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.INFO,
            "chunk_upload_completed",
            "Chunk stored successfully",
            node_id=node_id,
            chunk_id=chunk_id,
            size=total_bytes,
            duration_ms=duration_ms,
            outcome="success",
            status_code=200,
        )
        return {
            "chunk_id": chunk_id,
            "size": total_bytes,
            "sha256": actual_checksum,
        }
    except HTTPException:
        raise
    except Exception:
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.ERROR,
            "chunk_upload_failed",
            "Unexpected error storing chunk",
            node_id=node_id,
            chunk_id=chunk_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="internal_error",
            status_code=500,
            exc_info=True,
        )
        raise
    finally:
        if not replaced:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


@app.get("/chunks/{chunk_id}", dependencies=[Depends(verify_internal_token)])
def get_chunk(chunk_id: str, chunk_dir: Path = Depends(get_chunk_dir)):
    started = time.perf_counter()
    node_id = app.state.node_id
    safe_chunk_id = chunk_id if CHUNK_ID_PATTERN.fullmatch(chunk_id) and len(chunk_id) <= MAX_CHUNK_ID_LENGTH else None

    try:
        path = resolve_chunk_path(chunk_dir, chunk_id)
    except HTTPException:
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.WARNING,
            "chunk_download_failed",
            "Invalid chunk ID requested",
            node_id=node_id,
            chunk_id=safe_chunk_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="validation_error",
            status_code=400,
        )
        raise

    if not path.is_file():
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.INFO,
            "chunk_download_failed",
            "Chunk not found",
            node_id=node_id,
            chunk_id=chunk_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="not_found",
            status_code=404,
        )
        raise HTTPException(status_code=404, detail="Chunk not found")

    try:
        content = path.read_bytes()
    except OSError:
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.ERROR,
            "chunk_download_failed",
            "Failed reading chunk bytes",
            node_id=node_id,
            chunk_id=chunk_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="storage_io_error",
            status_code=500,
            exc_info=True,
        )
        raise

    duration_ms = round((time.perf_counter() - started) * 1000, 2)
    log_event(
        logging.INFO,
        "chunk_download_completed",
        "Chunk served successfully",
        node_id=node_id,
        chunk_id=chunk_id,
        size=len(content),
        duration_ms=duration_ms,
        outcome="success",
        status_code=200,
    )
    return Response(
        content=content,
        media_type="application/octet-stream",
    )


@app.delete("/chunks/{chunk_id}", dependencies=[Depends(verify_internal_token)])
def delete_chunk(chunk_id: str, chunk_dir: Path = Depends(get_chunk_dir)):
    started = time.perf_counter()
    node_id = app.state.node_id
    safe_chunk_id = chunk_id if CHUNK_ID_PATTERN.fullmatch(chunk_id) and len(chunk_id) <= MAX_CHUNK_ID_LENGTH else None

    try:
        path = resolve_chunk_path(chunk_dir, chunk_id)
    except HTTPException:
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.WARNING,
            "chunk_delete_failed",
            "Invalid chunk ID on delete",
            node_id=node_id,
            chunk_id=safe_chunk_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="validation_error",
            status_code=400,
        )
        raise

    try:
        path.unlink(missing_ok=True)
    except OSError:
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        log_event(
            logging.ERROR,
            "chunk_delete_failed",
            "Failed deleting chunk file",
            node_id=node_id,
            chunk_id=chunk_id,
            duration_ms=duration_ms,
            outcome="failure",
            error_category="storage_io_error",
            status_code=500,
            exc_info=True,
        )
        raise

    duration_ms = round((time.perf_counter() - started) * 1000, 2)
    log_event(
        logging.INFO,
        "chunk_delete_completed",
        "Chunk delete completed",
        node_id=node_id,
        chunk_id=chunk_id,
        duration_ms=duration_ms,
        outcome="success",
        status_code=200,
    )
    return {"message": "Chunk deleted", "chunk_id": chunk_id}
