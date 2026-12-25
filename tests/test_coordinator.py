import asyncio
import hashlib
import importlib.util
import sys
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


def load_coordinator_module():
    """Import coordinator/app/main.py without importing app.database or reading .env."""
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

    try:
        spec = importlib.util.spec_from_file_location(
            "coordinator_main_isolated",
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


class _StopLoop(BaseException):
    """Sentinel used to exit infinite background loops after one iteration."""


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


class _FakeResponse:
    def __init__(self, status_code=200, content=b"", text=""):
        self.status_code = status_code
        self.content = content
        self.text = text

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"HTTP {self.status_code}",
                request=httpx.Request("DELETE", "http://test"),
                response=httpx.Response(self.status_code),
            )


def _make_node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


class CoordinatorReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()
        self.client = TestClient(self.mod.app)
        self.addCleanup(self.client.close)
        self.addCleanup(self.mod.app.dependency_overrides.clear)

    def _override_db(self, fake_db):
        def _dep():
            yield fake_db

        self.mod.app.dependency_overrides[self.mod.get_db] = _dep

    def _make_upload_db(self, active_nodes):
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=active_nodes)
        return db

    def test_upload_success_preserves_response_contract(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = self._make_upload_db(nodes)
        self._override_db(db)

        posted_urls = []

        async def post_handler(url, **kwargs):
            posted_urls.append(url)
            return _FakeResponse(status_code=200)

        payload = b"hello-distributed-fs"
        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(post_handler=post_handler, **kw),
        ):
            resp = self.client.post(
                "/files",
                files={"file": ("hello.txt", payload, "text/plain")},
            )

        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["filename"], "hello.txt")
        self.assertEqual(body["size"], len(payload))
        self.assertEqual(body["chunk_size"], self.mod.CHUNK_SIZE)
        self.assertEqual(body["total_chunks"], 1)
        self.assertEqual(body["replication_factor"], 2)
        self.assertEqual(len(body["chunks"]), 1)
        self.assertEqual(posted_urls, ["http://node-1:9001/chunks", "http://node-2:9002/chunks"])
        db.commit.assert_called_once()
        db.rollback.assert_not_called()

    def test_upload_fewer_than_two_active_nodes_returns_503_without_db_writes(self):
        db = self._make_upload_db([_make_node("node-1", "http://node-1:9001")])
        self._override_db(db)

        with mock.patch.object(self.mod.httpx, "AsyncClient") as client_cls:
            resp = self.client.post(
                "/files",
                files={"file": ("hello.txt", b"data", "text/plain")},
            )

        self.assertEqual(resp.status_code, 503)
        self.assertEqual(
            resp.json(),
            {"detail": "At least 2 active storage nodes are required"},
        )
        db.add.assert_not_called()
        db.flush.assert_not_called()
        client_cls.assert_not_called()

    def test_upload_storage_node_non_200_returns_502_sanitized_and_cleans_up(self):
        nodes = [
            _make_node("node-1", "http://10.0.0.1:9001"),
            _make_node("node-2", "http://10.0.0.2:9002"),
        ]
        db = self._make_upload_db(nodes)
        self._override_db(db)

        deleted_urls = []
        secret_text = "internal-secret-token http://10.0.0.2:9002"

        async def post_handler(url, **kwargs):
            if "node-2" in url or "10.0.0.2" in url:
                return _FakeResponse(status_code=500, text=secret_text)
            return _FakeResponse(status_code=200)

        async def delete_handler(url, **kwargs):
            deleted_urls.append(url)
            raise httpx.ConnectError("cleanup node unreachable")

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(
                post_handler=post_handler,
                delete_handler=delete_handler,
                **kw,
            ),
        ), mock.patch.object(self.mod.logger, "error") as log_error, \
           mock.patch.object(self.mod.logger, "exception") as log_exc, \
           mock.patch.object(self.mod.logger, "warning") as log_warn:
            resp = self.client.post(
                "/files",
                files={"file": ("hello.txt", b"data", "text/plain")},
            )

        self.assertEqual(resp.status_code, 502)
        self.assertEqual(resp.json(), {"detail": "Upload failed due to a storage node error"})
        self.assertNotIn("internal-secret-token", resp.text)
        self.assertNotIn("10.0.0.2", resp.text)
        self.assertNotIn("node-2", resp.text)
        db.rollback.assert_called_once()
        db.commit.assert_not_called()
        self.assertEqual(len(deleted_urls), 1)
        self.assertTrue(deleted_urls[0].startswith("http://10.0.0.1:9001/chunks/"))
        log_error.assert_called_once()
        self.assertEqual(log_exc.call_count, 2)
        log_warn.assert_not_called()

    def test_upload_cleanup_client_initialization_failure_preserves_502(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = self._make_upload_db(nodes)
        self._override_db(db)

        client_calls = 0

        def client_factory(**kwargs):
            nonlocal client_calls
            client_calls += 1

            if client_calls == 1:
                async def post_handler(url, **kw):
                    if "node-2" in url:
                        return _FakeResponse(status_code=500)
                    return _FakeResponse(status_code=200)

                return _FakeAsyncClient(
                    post_handler=post_handler,
                    **kwargs,
                )

            raise RuntimeError("Cleanup client initialization failed")

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=client_factory,
        ), mock.patch.object(self.mod.logger, "exception") as log_exc:

            resp = self.client.post(
                "/files",
                files={"file": ("hello.txt", b"data", "text/plain")},
            )

        self.assertEqual(resp.status_code, 502)
        self.assertEqual(
            resp.json(),
            {"detail": "Upload failed due to a storage node error"},
        )
        self.assertNotIn("Cleanup client initialization failed", resp.text)
        db.rollback.assert_called_once()
        db.commit.assert_not_called()
        self.assertEqual(log_exc.call_count, 2)

    def test_upload_storage_node_http_error_returns_502_sanitized(self):
        nodes = [
            _make_node("node-1", "http://127.0.0.1:9001"),
            _make_node("node-2", "http://127.0.0.1:9002"),
        ]
        db = self._make_upload_db(nodes)
        self._override_db(db)

        async def post_handler(url, **kwargs):
            raise httpx.ConnectError("All connection attempts failed to http://127.0.0.1:9001")

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(post_handler=post_handler, **kw),
        ), mock.patch.object(self.mod.logger, "exception") as log_exc:
            resp = self.client.post(
                "/files",
                files={"file": ("hello.txt", b"data", "text/plain")},
            )

        self.assertEqual(resp.status_code, 502)
        self.assertEqual(resp.json(), {"detail": "Upload failed due to a storage node error"})
        self.assertNotIn("127.0.0.1:9001", resp.text)
        db.rollback.assert_called_once()
        log_exc.assert_called_once()

    def test_upload_unexpected_error_returns_500_sanitized(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = self._make_upload_db(nodes)
        db.flush.side_effect = RuntimeError("postgres password mismatch")
        self._override_db(db)

        async def ok_post(url, **kwargs):
            return _FakeResponse(status_code=200)

        async def ok_delete(url, **kwargs):
            return _FakeResponse(status_code=200)

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(
                post_handler=ok_post,
                delete_handler=ok_delete,
                **kw,
            ),
        ), mock.patch.object(self.mod.logger, "exception") as log_exc:
            resp = self.client.post(
                "/files",
                files={"file": ("hello.txt", b"data", "text/plain")},
            )

        self.assertEqual(resp.status_code, 500)
        self.assertEqual(resp.json(), {"detail": "Upload failed due to an internal server error"})
        self.assertNotIn("password", resp.text)
        db.rollback.assert_called_once()
        log_exc.assert_called_once()

    def test_upload_http_exception_not_converted_to_500(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = self._make_upload_db(nodes)
        db.flush.side_effect = HTTPException(status_code=418, detail="custom upstream state")
        self._override_db(db)

        async def ok_post(url, **kwargs):
            return _FakeResponse(status_code=200)

        async def ok_delete(url, **kwargs):
            return _FakeResponse(status_code=200)

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(
                post_handler=ok_post,
                delete_handler=ok_delete,
                **kw,
            ),
        ):
            resp = self.client.post(
                "/files",
                files={"file": ("hello.txt", b"data", "text/plain")},
            )

        self.assertEqual(resp.status_code, 418)
        self.assertEqual(resp.json(), {"detail": "custom upstream state"})
        db.rollback.assert_called_once()

    def test_health_check_loop_commits_and_closes_on_success(self):
        node1 = _make_node("node-1", "http://node-1:9001", status="inactive")
        node2 = _make_node("node-2", "http://node-2:9002", status="active")
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=[node1, node2])

        async def get_handler(url, **kwargs):
            if "node-1" in url:
                return _FakeResponse(status_code=200)
            return _FakeResponse(status_code=503)

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, **kw),
             ), mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep):
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.health_check_loop())

        self.assertEqual(node1.status, "active")
        self.assertEqual(node2.status, "inactive")
        db.commit.assert_called_once()
        db.rollback.assert_not_called()
        db.close.assert_called_once()

    def test_health_check_loop_closes_session_on_query_error(self):
        db = mock.MagicMock()
        db.query.side_effect = RuntimeError("db unavailable")

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep), \
             mock.patch.object(self.mod.logger, "exception") as log_exc:
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.health_check_loop())

        db.rollback.assert_called_once()
        db.close.assert_called_once()
        log_exc.assert_called_once()

    def test_health_check_loop_closes_session_on_commit_error(self):
        node1 = _make_node("node-1", "http://node-1:9001", status="inactive")
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=[node1])
        db.commit.side_effect = RuntimeError("commit failed")

        async def get_handler(url, **kwargs):
            return _FakeResponse(status_code=200)

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, **kw),
             ), mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep), \
             mock.patch.object(self.mod.logger, "exception") as log_exc:
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.health_check_loop())

        db.rollback.assert_called_once()
        db.close.assert_called_once()
        log_exc.assert_called_once()

    def test_health_check_loop_closes_session_on_cancelled_error(self):
        node1 = _make_node("node-1", "http://node-1:9001", status="active")
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=[node1])

        async def get_handler(url, **kwargs):
            raise asyncio.CancelledError()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, **kw),
             ):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(self.mod.health_check_loop())

        db.close.assert_called_once()

    def _build_repair_snapshot_db(self, active_nodes, chunks, replicas):
        db = mock.MagicMock()

        def query_side_effect(model):
            if model is self.mod.StorageNode:
                return _FakeQuery(all_result=active_nodes)
            if model is self.mod.FileMetadata:
                return _FakeQuery(all_result=[], first_result=None)
            if model is self.mod.FileChunk:
                q = _FakeQuery(all_result=chunks, first_result=chunks[0] if chunks else None)
                q.order_by = lambda *a, **kw: q
                q.limit = lambda *a, **kw: q
                return q
            if model is self.mod.ChunkReplica:
                return _FakeQuery(all_result=replicas, first_result=None)
            raise AssertionError(f"Unexpected model query: {model}")

        db.query.side_effect = query_side_effect
        return db

    def test_repair_loop_commits_backfilled_checksum_when_no_replicas_missing(self):
        payload = b"valid-chunk-bytes"
        expected_sha = hashlib.sha256(payload).hexdigest()
        node1 = _make_node("node-1", "http://node-1:9001")
        node2 = _make_node("node-2", "http://node-2:9002")
        chunk = types.SimpleNamespace(
            id="c1",
            file_id="f1",
            chunk_number=0,
            size=len(payload),
            checksum=None,
        )
        rep1 = types.SimpleNamespace(chunk_id="c1", node_id="node-1", chunk_key="f1_0")
        rep2 = types.SimpleNamespace(chunk_id="c1", node_id="node-2", chunk_key="f1_0")
        db = self._build_repair_snapshot_db([node1, node2], [chunk], [rep1, rep2])

        async def get_handler(url, **kwargs):
            if url.endswith("/chunks"):
                r = _FakeResponse(status_code=200)
                r.json = lambda: {"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]}
                return r
            return _FakeResponse(status_code=200, content=payload)

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, **kw),
             ), mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep):
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.repair_replica_loop())

        self.assertEqual(chunk.checksum, expected_sha)
        db.commit.assert_called_once()
        db.rollback.assert_not_called()
        self.assertEqual(db.close.call_count, 3)  # advisory lock + snapshot + checksum backfill

    def test_repair_loop_persists_backfilled_checksum_even_if_repair_post_fails(self):
        payload = b"single-good-copy"
        expected_sha = hashlib.sha256(payload).hexdigest()
        node1 = _make_node("node-1", "http://node-1:9001")
        node2 = _make_node("node-2", "http://node-2:9002")
        chunk = types.SimpleNamespace(
            id="c1",
            file_id="f1",
            chunk_number=0,
            size=len(payload),
            checksum=None,
        )
        rep1 = types.SimpleNamespace(chunk_id="c1", node_id="node-1", chunk_key="f1_0")
        db = self._build_repair_snapshot_db([node1, node2], [chunk], [rep1])

        events = []

        def record_commit():
            events.append(("commit", chunk.checksum))

        db.commit.side_effect = record_commit

        async def get_handler(url, **kwargs):
            if url.endswith("/chunks"):
                r = _FakeResponse(status_code=200)
                if "node-1" in url:
                    r.json = lambda: {"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]}
                else:
                    r.json = lambda: {"chunks": []}
                return r
            return _FakeResponse(status_code=200, content=payload)

        async def post_handler(url, **kwargs):
            events.append(("post", chunk.checksum))
            raise httpx.ConnectError("node-2 unreachable")

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(
                     get_handler=get_handler,
                     post_handler=post_handler,
                     **kw,
                 ),
             ), mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep):
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.repair_replica_loop())

        self.assertEqual(
            events,
            [
                ("commit", expected_sha),
                ("post", expected_sha),
            ],
        )
        self.assertEqual(db.close.call_count, 3)  # advisory lock + snapshot + checksum backfill

    def test_repair_loop_skips_extra_commit_when_checksum_already_set_and_healthy(self):
        payload = b"already-verified"
        existing_sha = hashlib.sha256(payload).hexdigest()
        node1 = _make_node("node-1", "http://node-1:9001")
        node2 = _make_node("node-2", "http://node-2:9002")
        chunk = types.SimpleNamespace(
            id="c1",
            file_id="f1",
            chunk_number=0,
            size=len(payload),
            checksum=existing_sha,
        )
        rep1 = types.SimpleNamespace(chunk_id="c1", node_id="node-1", chunk_key="f1_0")
        rep2 = types.SimpleNamespace(chunk_id="c1", node_id="node-2", chunk_key="f1_0")
        db = self._build_repair_snapshot_db([node1, node2], [chunk], [rep1, rep2])

        async def get_handler(url, **kwargs):
            if url.endswith("/chunks"):
                r = _FakeResponse(status_code=200)
                r.json = lambda: {"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]}
                return r
            raise AssertionError("Metadata-first repair must not download healthy chunks")

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, **kw),
             ), mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep):
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.repair_replica_loop())

        db.commit.assert_not_called()
        db.rollback.assert_not_called()
        self.assertEqual(db.close.call_count, 2)  # advisory lock + snapshot

    def test_repair_loop_handles_checksum_commit_failure_cleanly(self):
        payload = b"needs-backfill"
        node1 = _make_node("node-1", "http://node-1:9001")
        node2 = _make_node("node-2", "http://node-2:9002")
        chunk = types.SimpleNamespace(
            id="c1",
            file_id="f1",
            chunk_number=0,
            size=len(payload),
            checksum=None,
        )
        rep1 = types.SimpleNamespace(chunk_id="c1", node_id="node-1", chunk_key="f1_0")
        db = self._build_repair_snapshot_db([node1, node2], [chunk], [rep1])
        db.commit.side_effect = RuntimeError("db write error")

        async def get_handler(url, **kwargs):
            if url.endswith("/chunks"):
                r = _FakeResponse(status_code=200)
                if "node-1" in url:
                    r.json = lambda: {"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]}
                else:
                    r.json = lambda: {"chunks": []}
                return r
            return _FakeResponse(status_code=200, content=payload)

        async def post_handler(url, **kwargs):
            raise AssertionError("Repair POST should not run if checksum commit failed")

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(
                     get_handler=get_handler,
                     post_handler=post_handler,
                     **kw,
                 ),
             ), mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep), \
             mock.patch.object(self.mod.logger, "exception") as log_exc:
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.repair_replica_loop())

        db.rollback.assert_called_once()
        self.assertEqual(db.close.call_count, 3)  # advisory lock + snapshot + failed checksum commit
        log_exc.assert_called_once()

    def test_upload_active_node_query_error_returns_500_sanitized(self):
        db = mock.MagicMock()
        db.query.side_effect = RuntimeError("database connection details")
        self._override_db(db)

        resp = self.client.post(
            "/files",
            files={"file": ("hello.txt", b"data", "text/plain")},
        )

        self.assertEqual(resp.status_code, 500)
        self.assertEqual(
            resp.json(),
            {"detail": "Upload failed due to an internal server error"},
        )
        self.assertNotIn("database connection details", resp.text)
        db.rollback.assert_called_once()
        db.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
