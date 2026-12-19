import hashlib
import hmac
import os
import re
import tempfile
import time
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse, Response
from starlette.concurrency import run_in_threadpool
from starlette.types import ASGIApp, Message, Receive, Scope, Send

DEFAULT_NODE_ID = "node-1"
DEFAULT_CHUNK_DIR = Path(__file__).resolve().parent / "chunks"
DEFAULT_MAX_CHUNK_BYTES = 2 * 1024 * 1024  # 2 MiB
MULTIPART_OVERHEAD_BYTES = 64 * 1024  # 64 KiB allowance for multipart framing
MAX_CHUNK_ID_LENGTH = 128
READ_BLOCK_SIZE = 64 * 1024
REPLACE_MAX_ATTEMPTS = 5
REPLACE_BASE_DELAY_SECONDS = 0.05

CHUNK_ID_PATTERN = re.compile(r"[a-fA-F0-9_-]+")
CHECKSUM_PATTERN = re.compile(r"[a-fA-F0-9]{64}")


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
app = FastAPI(title=f"Distributed Storage Node ({_initial_node_id})")
app.state.node_id = _initial_node_id
app.state.max_chunk_bytes = _parse_max_chunk_bytes()
app.add_middleware(ChunkRequestSizeLimitMiddleware)


@app.get("/")
def root():
    return {"message": "Storage node is running", "node_id": app.state.node_id}


@app.get("/health")
def health(chunk_dir: Path = Depends(get_chunk_dir)):
    try:
        chunk_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise HTTPException(
            status_code=503,
            detail="Storage chunk directory is unavailable",
        ) from exc

    if not chunk_dir.is_dir() or not os.access(chunk_dir, os.R_OK | os.W_OK):
        raise HTTPException(
            status_code=503,
            detail="Storage chunk directory is unavailable or not writable",
        )

    return {"status": "healthy", "node_id": app.state.node_id}


@app.post("/chunks")
async def store_chunk(
    request: Request,
    chunk_id: str = Form(...),
    file: UploadFile = File(...),
    expected_checksum: Optional[str] = Form(default=None),
    chunk_dir: Path = Depends(get_chunk_dir),
):
    target_path = resolve_chunk_path(chunk_dir, chunk_id)
    normalized_expected = validate_expected_checksum(expected_checksum)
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
            raise HTTPException(
                status_code=400,
                detail="Chunk checksum does not match expected_checksum",
            )

        try:
            await run_in_threadpool(replace_with_retry, tmp_path, target_path)
            replaced = True
        except PermissionError as exc:
            raise HTTPException(
                status_code=503,
                detail="Chunk file is temporarily locked; retry the upload",
            ) from exc

        return {
            "chunk_id": chunk_id,
            "size": total_bytes,
            "sha256": actual_checksum,
        }
    finally:
        if not replaced:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


@app.get("/chunks/{chunk_id}")
def get_chunk(chunk_id: str, chunk_dir: Path = Depends(get_chunk_dir)):
    path = resolve_chunk_path(chunk_dir, chunk_id)

    if not path.is_file():
        raise HTTPException(status_code=404, detail="Chunk not found")

    return Response(
        content=path.read_bytes(),
        media_type="application/octet-stream",
    )


@app.delete("/chunks/{chunk_id}")
def delete_chunk(chunk_id: str, chunk_dir: Path = Depends(get_chunk_dir)):
    path = resolve_chunk_path(chunk_dir, chunk_id)
    path.unlink(missing_ok=True)

    return {"message": "Chunk deleted", "chunk_id": chunk_id}
