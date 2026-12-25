import asyncio
import hashlib
import importlib.util
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

import httpx
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy.orm import declarative_base

REPO_ROOT = Path(__file__).resolve().parent.parent
COORDINATOR_DIR = REPO_ROOT / "coordinator"
COORDINATOR_MAIN_FILE = COORDINATOR_DIR / "app" / "main.py"
STORAGE_NODE_MAIN_FILE = REPO_ROOT / "storage-node" / "app" / "main.py"


def load_coordinator_module(env_overrides=None):
    saved_modules = {}
    keys_to_manage = ("app", "app.database", "app.models")
    for key in keys_to_manage:
        if key in sys.modules:
            saved_modules[key] = sys.modules[key]

    fake_app_pkg = types.ModuleType("app")
    fake_app_pkg.__path__ = [str(COORDINATOR_DIR / "app")]

    fake_db_mod = types.ModuleType("app.database")
    fake_db_mod.Base = declarative_base()
    fake_db_mod.SessionLocal = mock.MagicMock(name="StubSessionLocal")

    def fake_get_db():
        db = fake_db_mod.SessionLocal()
        try:
            yield db
        finally:
            db.close()

    fake_db_mod.get_db = fake_get_db

    sys.modules["app"] = fake_app_pkg
    sys.modules["app.database"] = fake_db_mod
    sys.modules.pop("app.models", None)

    env_keys = (
        "MAX_FILE_SIZE",
        "ORPHAN_GC_ENABLED",
        "ORPHAN_GC_DRY_RUN",
        "ORPHAN_GC_GRACE_SECONDS",
        "ORPHAN_GC_INTERVAL_SECONDS",
    )
    clean_env = {k: v for k, v in os.environ.items() if k not in env_keys}
    if env_overrides:
        clean_env.update(env_overrides)

    try:
        with mock.patch.dict(os.environ, clean_env, clear=True):
            spec = importlib.util.spec_from_file_location(
                "coordinator_admission_gc_isolated",
                COORDINATOR_MAIN_FILE,
            )
            if spec is None or spec.loader is None:
                raise RuntimeError(f"Could not load module from {COORDINATOR_MAIN_FILE}")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module
    finally:
        for key in keys_to_manage:
            if key in saved_modules:
                sys.modules[key] = saved_modules[key]
            else:
                sys.modules.pop(key, None)


def load_storage_node_module(chunk_dir: Path, node_id: str = "node-gc-test"):
    env = {"NODE_ID": node_id, "CHUNK_DIR": str(chunk_dir)}
    with mock.patch.dict(os.environ, env, clear=False):
        spec = importlib.util.spec_from_file_location(
            "storage_node_gc_test",
            STORAGE_NODE_MAIN_FILE,
        )
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Could not load module from {STORAGE_NODE_MAIN_FILE}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


class _FakeUploadFile:
    def __init__(self, data: bytes, filename: str = "test.bin"):
        self.filename = filename
        self._data = data
        self._pos = 0

    async def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            raise AssertionError("Whole-file read(-1) is forbidden")
        take = min(size, len(self._data) - self._pos)
        if take <= 0:
            return b""
        start = self._pos
        self._pos += take
        return self._data[start:self._pos]


class _FakeQuery:
    def __init__(self, all_result=None, first_result=None):
        self._all_result = all_result if all_result is not None else []
        self._first_result = first_result

    def filter(self, *args, **kwargs):
        return self

    def all(self):
        return self._all_result

    def first(self):
        return self._first_result


class _FakeResponse:
    def __init__(self, status_code=200, json_data=None, text="", raise_json=False):
        self.status_code = status_code
        self._json_data = json_data
        self.text = text
        self._raise_json = raise_json

    def json(self):
        if self._raise_json:
            raise ValueError("invalid json")
        return self._json_data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"HTTP {self.status_code}",
                request=httpx.Request("DELETE", "http://test"),
                response=httpx.Response(self.status_code),
            )


class _FakeAsyncClient:
    def __init__(self, get_handler=None, post_handler=None, delete_handler=None, **kwargs):
        self.get_handler = get_handler
        self.post_handler = post_handler
        self.delete_handler = delete_handler

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def get(self, url, **kwargs):
        if self.get_handler is None:
            raise AssertionError(f"Unexpected GET {url}")
        return await self.get_handler(url, **kwargs)

    async def post(self, url, **kwargs):
        if self.post_handler is None:
            raise AssertionError(f"Unexpected POST {url}")
        return await self.post_handler(url, **kwargs)

    async def delete(self, url, **kwargs):
        if self.delete_handler is None:
            raise AssertionError(f"Unexpected DELETE {url}")
        return await self.delete_handler(url, **kwargs)


async def _run_asgi_post_files(app, headers, body_parts):
    consumed = 0
    sent = []
    idx = 0

    async def receive():
        nonlocal consumed, idx
        if idx >= len(body_parts):
            return {"type": "http.request", "body": b"", "more_body": False}
        part = body_parts[idx]
        idx += 1
        consumed += len(part)
        return {
            "type": "http.request",
            "body": part,
            "more_body": idx < len(body_parts),
        }

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/files",
        "raw_path": b"/files",
        "query_string": b"",
        "headers": headers,
        "app": app,
    }
    await app(scope, receive, send)
    return consumed, sent


def _multipart_parts(payload_len: int, part_size: int = 16384):
    preamble = (
        b"--bound\r\n"
        b'Content-Disposition: form-data; name="file"; filename="upload.bin"\r\n'
        b"Content-Type: application/octet-stream\r\n\r\n"
    )
    epilogue = b"\r\n--bound--\r\n"
    parts = [preamble]
    remaining = payload_len
    while remaining > 0:
        take = min(part_size, remaining)
        parts.append(b"x" * take)
        remaining -= take
    parts.append(epilogue)
    return parts


def _make_node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


def _make_replica(node_id, chunk_key):
    return types.SimpleNamespace(node_id=node_id, chunk_key=chunk_key)


class UploadAdmissionControlTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()

    def test_defaults_and_env_validation(self):
        self.assertEqual(self.mod.app.state.max_file_size, 500 * 1024 * 1024)
        self.assertFalse(self.mod.app.state.orphan_gc_enabled)
        self.assertTrue(self.mod.app.state.orphan_gc_dry_run)
        self.assertEqual(self.mod.app.state.orphan_gc_grace_seconds, 3600)

        custom = load_coordinator_module({
            "MAX_FILE_SIZE": "1048576",
            "ORPHAN_GC_ENABLED": "true",
            "ORPHAN_GC_DRY_RUN": "false",
            "ORPHAN_GC_GRACE_SECONDS": "120",
        })
        self.assertEqual(custom.app.state.max_file_size, 1048576)
        self.assertTrue(custom.app.state.orphan_gc_enabled)
        self.assertFalse(custom.app.state.orphan_gc_dry_run)
        self.assertEqual(custom.app.state.orphan_gc_grace_seconds, 120)

        for bad in ({"MAX_FILE_SIZE": "0"}, {"MAX_FILE_SIZE": "-5"}, {"MAX_FILE_SIZE": "abc"}):
            with self.assertRaises(RuntimeError):
                load_coordinator_module(bad)
        with self.assertRaises(RuntimeError):
            load_coordinator_module({"ORPHAN_GC_ENABLED": "maybe"})
        with self.assertRaises(RuntimeError):
            load_coordinator_module({"ORPHAN_GC_GRACE_SECONDS": "-1"})

    def test_middleware_rejects_oversized_content_length_before_reading_body(self):
        self.mod.app.state.max_file_size = 1024
        max_req = 1024 + self.mod.UPLOAD_MULTIPART_OVERHEAD_BYTES

        consumed, sent = asyncio.run(
            _run_asgi_post_files(
                self.mod.app,
                [(b"content-length", str(max_req + 1).encode("ascii"))],
                [b"z" * 1024],
            )
        )
        self.assertEqual(sent[0]["status"], 413)
        self.assertEqual(consumed, 0)

    def test_middleware_rejects_invalid_negative_and_conflicting_content_length(self):
        for headers in (
            [(b"content-length", b"not-a-number")],
            [(b"content-length", b"-10")],
            [(b"content-length", b"100"), (b"content-length", b"200")],
        ):
            with self.subTest(headers=headers):
                consumed, sent = asyncio.run(
                    _run_asgi_post_files(self.mod.app, headers, [b"data"])
                )
                self.assertEqual(sent[0]["status"], 400)
                self.assertEqual(consumed, 0)

    def test_middleware_rejects_missing_content_length_stream_early(self):
        self.mod.app.state.max_file_size = 1024
        parts = _multipart_parts(self.mod.UPLOAD_MULTIPART_OVERHEAD_BYTES + 200_000, part_size=32_768)
        total = sum(len(p) for p in parts)

        consumed, sent = asyncio.run(
            _run_asgi_post_files(
                self.mod.app,
                [(b"content-type", b"multipart/form-data; boundary=bound")],
                parts,
            )
        )
        self.assertEqual(sent[0]["status"], 413)
        self.assertLess(consumed, total)

    def test_middleware_rejects_misleading_small_content_length_early(self):
        self.mod.app.state.max_file_size = 1024
        parts = _multipart_parts(self.mod.UPLOAD_MULTIPART_OVERHEAD_BYTES + 200_000, part_size=32_768)
        total = sum(len(p) for p in parts)

        consumed, sent = asyncio.run(
            _run_asgi_post_files(
                self.mod.app,
                [
                    (b"content-length", b"50"),
                    (b"content-type", b"multipart/form-data; boundary=bound"),
                ],
                parts,
            )
        )
        self.assertEqual(sent[0]["status"], 413)
        self.assertLess(consumed, total)

    def test_upload_boundary_exact_max_succeeds_and_plus_one_returns_413_with_cleanup(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        self.mod.app.state.max_file_size = self.mod.CHUNK_SIZE + 512

        # Exact boundary: CHUNK_SIZE + 512 succeeds
        db_ok = mock.MagicMock()
        db_ok.query.return_value = _FakeQuery(all_result=nodes)
        exact_payload = b"A" * (self.mod.CHUNK_SIZE + 512)
        upload_ok = _FakeUploadFile(exact_payload, filename="exact.bin")

        async def ok_post(url, **kwargs):
            return _FakeResponse(status_code=200)

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(post_handler=ok_post, **kw),
        ):
            result = asyncio.run(self.mod.upload_file(file=upload_ok, db=db_ok))

        self.assertEqual(result["size"], len(exact_payload))
        self.assertEqual(result["total_chunks"], 2)
        self.assertEqual(self.mod._active_uploads, set())
        db_ok.commit.assert_called_once()

        # Boundary + 1: chunk 0 uploaded, chunk 1 rejected with 413, chunk 0 cleaned up
        db_over = mock.MagicMock()
        db_over.query.return_value = _FakeQuery(all_result=nodes)
        over_payload = b"B" * (self.mod.CHUNK_SIZE + 513)
        upload_over = _FakeUploadFile(over_payload, filename="over.bin")
        deleted_urls = []

        async def delete_handler(url, **kwargs):
            deleted_urls.append(url)
            return _FakeResponse(status_code=200)

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(
                post_handler=ok_post,
                delete_handler=delete_handler,
                **kw,
            ),
        ):
            with self.assertRaises(HTTPException) as ctx:
                asyncio.run(self.mod.upload_file(file=upload_over, db=db_over))

        self.assertEqual(ctx.exception.status_code, 413)
        self.assertEqual(len(deleted_urls), 2)
        self.assertEqual(self.mod._active_uploads, set())
        db_over.add.assert_not_called()
        db_over.commit.assert_not_called()
        db_over.rollback.assert_called_once()

    def test_interrupted_upload_clears_active_tracking_and_cleans_chunks(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=nodes)
        payload = (b"C" * self.mod.CHUNK_SIZE) + (b"D" * 1024)
        upload = _FakeUploadFile(payload, filename="interrupted.bin")
        seen_active_during_post = []
        deleted = []

        async def post_handler(url, data=None, **kwargs):
            seen_active_during_post.append(set(self.mod._active_uploads))
            if data["chunk_id"].endswith("_1"):
                raise asyncio.CancelledError()
            return _FakeResponse(status_code=200)

        async def delete_handler(url, **kwargs):
            deleted.append(url)
            return _FakeResponse(status_code=200)

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(
                post_handler=post_handler,
                delete_handler=delete_handler,
                **kw,
            ),
        ):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(self.mod.upload_file(file=upload, db=db))

        self.assertTrue(all(len(s) == 1 for s in seen_active_during_post))
        self.assertEqual(self.mod._active_uploads, set())
        self.assertEqual(len(deleted), 2)


class StorageNodeListChunksTests(unittest.TestCase):
    def test_list_chunks_filters_invalid_and_temp_files_in_temp_dir(self):
        with tempfile.TemporaryDirectory(prefix="dfs_list_chunks_") as tmp:
            chunk_dir = Path(tmp) / "chunks"
            chunk_dir.mkdir()
            valid_id = "11111111-2222-3333-4444-555555555555_0"
            (chunk_dir / valid_id).write_bytes(b"hello-world")
            (chunk_dir / ".11111111.abc.tmp").write_bytes(b"temp-data")
            (chunk_dir / "bad.name").write_bytes(b"ignored")

            mod = load_storage_node_module(chunk_dir, node_id="node-list-test")
            with mock.patch.dict(os.environ, {"CHUNK_DIR": str(chunk_dir)}, clear=False):
                client = TestClient(mod.app)
                try:
                    resp = client.get("/chunks")
                finally:
                    client.close()

            self.assertEqual(resp.status_code, 200)
            body = resp.json()
            self.assertEqual(body["node_id"], "node-list-test")
            self.assertEqual(len(body["chunks"]), 1)
            entry = body["chunks"][0]
            self.assertEqual(entry["chunk_id"], valid_id)
            self.assertEqual(entry["size"], len(b"hello-world"))
            self.assertIsInstance(entry["mtime"], (int, float))


class OrphanChunkGCTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()
        self.now = 10_000.0
        self.grace = 3600

    def _make_snapshot_db(self, nodes, replicas):
        db = mock.MagicMock()

        def query_side_effect(model):
            if model is self.mod.StorageNode:
                return _FakeQuery(all_result=nodes)
            if model is self.mod.ChunkReplica:
                return _FakeQuery(all_result=replicas)
            raise AssertionError(f"Unexpected query: {model}")

        db.query.side_effect = query_side_effect
        return db

    def test_gc_protects_referenced_active_and_grace_period_chunks(self):
        nodes = [_make_node("node-1", "http://node-1:9001")]
        replicas = [_make_replica("node-1", "file-ref_0")]
        snapshot_db = self._make_snapshot_db(nodes, replicas)

        node_entries = [
            {"chunk_id": "file-ref_0", "size": 10, "mtime": self.now - 9000},     # referenced
            {"chunk_id": "file-active_0", "size": 10, "mtime": self.now - 9000},  # active upload
            {"chunk_id": "file-recent_0", "size": 10, "mtime": self.now - 100},   # within grace
            {"chunk_id": "file-orphan_0", "size": 10, "mtime": self.now - 7200},  # true orphan
        ]
        deleted = []

        async def get_handler(url, **kwargs):
            return _FakeResponse(status_code=200, json_data={"chunks": node_entries})

        async def delete_handler(url, **kwargs):
            deleted.append(url)
            return _FakeResponse(status_code=200)

        with mock.patch.object(self.mod, "SessionLocal", return_value=snapshot_db), \
             mock.patch.object(self.mod, "_is_replica_referenced_in_db", return_value=False), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(
                     get_handler=get_handler,
                     delete_handler=delete_handler,
                     **kw,
                 ),
             ):
            summary = asyncio.run(
                self.mod.run_orphan_chunk_gc_once(
                    grace_period_seconds=self.grace,
                    dry_run=False,
                    time_fn=lambda: self.now,
                    active_uploads={"file-active"},
                )
            )

        self.assertEqual(deleted, ["http://node-1:9001/chunks/file-orphan_0"])
        self.assertEqual(summary["kept_referenced"], 1)
        self.assertEqual(summary["skipped_active_upload"], 1)
        self.assertEqual(summary["skipped_grace_period"], 1)
        self.assertEqual(summary["deleted"], 1)
        self.assertEqual(summary["failed_deletes"], 0)
        snapshot_db.close.assert_called_once()

    def test_gc_dry_run_never_deletes(self):
        nodes = [_make_node("node-1", "http://node-1:9001")]
        snapshot_db = self._make_snapshot_db(nodes, [])
        node_entries = [{"chunk_id": "file-old_0", "size": 10, "mtime": self.now - 7200}]

        async def get_handler(url, **kwargs):
            return _FakeResponse(status_code=200, json_data={"chunks": node_entries})

        async def delete_handler(url, **kwargs):
            raise AssertionError("DELETE must not be called in dry_run mode")

        with mock.patch.object(self.mod, "SessionLocal", return_value=snapshot_db), \
             mock.patch.object(self.mod, "_is_replica_referenced_in_db", return_value=False), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(
                     get_handler=get_handler,
                     delete_handler=delete_handler,
                     **kw,
                 ),
             ):
            summary = asyncio.run(
                self.mod.run_orphan_chunk_gc_once(
                    grace_period_seconds=self.grace,
                    dry_run=True,
                    time_fn=lambda: self.now,
                    active_uploads=set(),
                )
            )

        self.assertEqual(summary["dry_run_candidates"], 1)
        self.assertEqual(summary["deleted"], 0)

    def test_gc_aborts_completely_on_snapshot_db_failure(self):
        db = mock.MagicMock()
        db.query.side_effect = RuntimeError("db temporarily down")

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod.httpx, "AsyncClient") as client_cls:
            summary = asyncio.run(
                self.mod.run_orphan_chunk_gc_once(
                    grace_period_seconds=self.grace,
                    dry_run=False,
                    time_fn=lambda: self.now,
                    active_uploads=set(),
                )
            )

        self.assertTrue(summary["aborted"])
        self.assertEqual(summary["deleted"], 0)
        db.rollback.assert_called_once()
        db.close.assert_called_once()
        client_cls.assert_not_called()

    def test_gc_skips_when_reverification_finds_reference_or_db_error(self):
        nodes = [_make_node("node-1", "http://node-1:9001")]
        snapshot_db = self._make_snapshot_db(nodes, [])
        node_entries = [
            {"chunk_id": "file-race_0", "size": 10, "mtime": self.now - 7200},
            {"chunk_id": "file-dberr_0", "size": 10, "mtime": self.now - 7200},
        ]

        async def get_handler(url, **kwargs):
            return _FakeResponse(status_code=200, json_data={"chunks": node_entries})

        async def delete_handler(url, **kwargs):
            raise AssertionError("DELETE must not run when re-verification protects or fails")

        reverify_effects = [True, RuntimeError("db blip")]

        with mock.patch.object(self.mod, "SessionLocal", return_value=snapshot_db), \
             mock.patch.object(self.mod, "_is_replica_referenced_in_db", side_effect=reverify_effects), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(
                     get_handler=get_handler,
                     delete_handler=delete_handler,
                     **kw,
                 ),
             ):
            summary = asyncio.run(
                self.mod.run_orphan_chunk_gc_once(
                    grace_period_seconds=self.grace,
                    dry_run=False,
                    time_fn=lambda: self.now,
                    active_uploads=set(),
                )
            )

        self.assertEqual(summary["skipped_reverified_referenced"], 1)
        self.assertEqual(summary["skipped_nodes"], 1)
        self.assertEqual(summary["deleted"], 0)

    def test_gc_skips_node_on_null_chunk_key_or_network_error(self):
        nodes = [
            _make_node("node-null", "http://node-null:9001"),
            _make_node("node-err", "http://node-err:9002"),
            _make_node("node-badjson", "http://node-badjson:9003"),
        ]
        replicas = [_make_replica("node-null", None)]
        snapshot_db = self._make_snapshot_db(nodes, replicas)

        async def get_handler(url, **kwargs):
            if "node-err" in url:
                raise httpx.ConnectError("transient network error")
            if "node-badjson" in url:
                return _FakeResponse(status_code=200, raise_json=True)
            raise AssertionError(f"Should have skipped {url}")

        with mock.patch.object(self.mod, "SessionLocal", return_value=snapshot_db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, **kw),
             ):
            summary = asyncio.run(
                self.mod.run_orphan_chunk_gc_once(
                    grace_period_seconds=self.grace,
                    dry_run=False,
                    time_fn=lambda: self.now,
                    active_uploads=set(),
                )
            )

        self.assertEqual(summary["skipped_nodes"], 3)
        self.assertEqual(summary["deleted"], 0)

    def test_gc_logs_and_counts_failed_delete_without_crashing(self):
        nodes = [_make_node("node-1", "http://node-1:9001")]
        snapshot_db = self._make_snapshot_db(nodes, [])
        node_entries = [
            {"chunk_id": "file-fail1_0", "size": 10, "mtime": self.now - 7200},
            {"chunk_id": "file-fail2_0", "size": 10, "mtime": self.now - 7200},
        ]

        async def get_handler(url, **kwargs):
            return _FakeResponse(status_code=200, json_data={"chunks": node_entries})

        async def delete_handler(url, **kwargs):
            if "fail1" in url:
                return _FakeResponse(status_code=503)
            raise httpx.ConnectError("node went away")

        with mock.patch.object(self.mod, "SessionLocal", return_value=snapshot_db), \
             mock.patch.object(self.mod, "_is_replica_referenced_in_db", return_value=False), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(
                     get_handler=get_handler,
                     delete_handler=delete_handler,
                     **kw,
                 ),
             ):
            summary = asyncio.run(
                self.mod.run_orphan_chunk_gc_once(
                    grace_period_seconds=self.grace,
                    dry_run=False,
                    time_fn=lambda: self.now,
                    active_uploads=set(),
                )
            )

        self.assertEqual(summary["deleted"], 0)
        self.assertEqual(summary["failed_deletes"], 2)


if __name__ == "__main__":
    unittest.main()
