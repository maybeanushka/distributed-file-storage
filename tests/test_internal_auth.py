import asyncio
import hashlib
import importlib.util
import logging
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

TEST_SECRET = "test-shared-secret-value-9876543210"
WRONG_SECRET = "wrong-shared-secret-value-0000000000"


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
        "INTERNAL_AUTH_REQUIRED",
        "INTERNAL_API_TOKEN",
        "ORPHAN_GC_ENABLED",
        "ORPHAN_GC_DRY_RUN",
    )
    clean_env = {k: v for k, v in os.environ.items() if k not in env_keys}
    if env_overrides:
        clean_env.update(env_overrides)

    try:
        with mock.patch.dict(os.environ, clean_env, clear=True):
            spec = importlib.util.spec_from_file_location(
                "coordinator_auth_isolated",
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


def load_storage_node_module(label: str, env_overrides=None):
    env_keys = ("NODE_ID", "CHUNK_DIR", "MAX_CHUNK_BYTES", "INTERNAL_AUTH_REQUIRED", "INTERNAL_API_TOKEN")
    clean_env = {k: v for k, v in os.environ.items() if k not in env_keys}
    if env_overrides:
        clean_env.update(env_overrides)

    with mock.patch.dict(os.environ, clean_env, clear=True):
        spec = importlib.util.spec_from_file_location(
            f"storage_node_auth_{label}",
            STORAGE_NODE_MAIN_FILE,
        )
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Could not load module from {STORAGE_NODE_MAIN_FILE}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


class _FakeQuery:
    def __init__(self, all_result=None, first_result=None):
        self._all_result = all_result if all_result is not None else []
        self._first_result = first_result

    def filter(self, *args, **kwargs):
        return self

    def order_by(self, *args, **kwargs):
        return self

    def limit(self, *args, **kwargs):
        return self

    def all(self):
        return list(self._all_result)

    def first(self):
        return self._first_result


class _FakeUploadFile:
    def __init__(self, data: bytes, filename: str = "secret_test.bin"):
        self.filename = filename
        self._data = data
        self._pos = 0

    async def read(self, size: int = -1) -> bytes:
        take = min(size, len(self._data) - self._pos)
        if take <= 0:
            return b""
        start = self._pos
        self._pos += take
        return self._data[start:self._pos]


class _CapturingAsyncClient:
    def __init__(self, recorded_headers, response_fn=None, stream_fn=None, headers=None, **kwargs):
        self.headers = dict(headers or {})
        self.recorded_headers = recorded_headers
        self.response_fn = response_fn
        self.stream_fn = stream_fn

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def aclose(self):
        pass

    async def get(self, url, **kwargs):
        self.recorded_headers.append(("GET", url, dict(self.headers)))
        return self.response_fn("GET", url, **kwargs)

    async def post(self, url, **kwargs):
        self.recorded_headers.append(("POST", url, dict(self.headers)))
        return self.response_fn("POST", url, **kwargs)

    async def delete(self, url, **kwargs):
        self.recorded_headers.append(("DELETE", url, dict(self.headers)))
        return self.response_fn("DELETE", url, **kwargs)

    def stream(self, method, url, **kwargs):
        self.recorded_headers.append((f"STREAM:{method}", url, dict(self.headers)))
        resp = self.stream_fn(method, url, **kwargs)

        class _Ctx:
            async def __aenter__(self_inner):
                return resp

            async def __aexit__(self_inner, exc_type, exc, tb):
                return False

        return _Ctx()


class _SimpleResponse:
    def __init__(self, status_code=200, content=b"", json_data=None, text=""):
        self.status_code = status_code
        self.content = content
        self._json_data = json_data
        self.text = text

    def json(self):
        return self._json_data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"HTTP {self.status_code}",
                request=httpx.Request("DELETE", "http://test"),
                response=httpx.Response(self.status_code),
            )

    async def aiter_bytes(self):
        if self.content:
            yield self.content


def _node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


class StorageNodeInternalAuthTests(unittest.TestCase):
    def test_startup_fails_safely_when_auth_required_without_valid_secret(self):
        with self.assertRaises(RuntimeError):
            load_storage_node_module("missing_secret", {"INTERNAL_AUTH_REQUIRED": "true"})
        with self.assertRaises(RuntimeError):
            load_storage_node_module("blank_secret", {"INTERNAL_API_TOKEN": "   "})
        with self.assertRaises(RuntimeError):
            load_storage_node_module("bad_flag", {"INTERNAL_AUTH_REQUIRED": "maybe"})

    def test_protected_chunk_endpoints_require_valid_secret_and_health_stays_open(self):
        with tempfile.TemporaryDirectory(prefix="dfs_auth_node_") as tmp:
            chunk_dir = Path(tmp) / "chunks"
            chunk_dir.mkdir(parents=True, exist_ok=True)
            env = {
                "NODE_ID": "node-auth-1",
                "CHUNK_DIR": str(chunk_dir),
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_SECRET,
            }
            mod = load_storage_node_module("protected", env)
            chunk_id = "11111111_0"
            payload = b"protected-chunk-bytes"
            sha = hashlib.sha256(payload).hexdigest()

            with mock.patch.dict(os.environ, env, clear=False):
                client = TestClient(mod.app)
                try:
                    # Public liveness/health endpoints remain reachable without token
                    root_resp = client.get("/")
                    self.assertEqual(root_resp.status_code, 200)
                    self.assertNotIn(TEST_SECRET, root_resp.text)

                    health_resp = client.get("/health")
                    self.assertEqual(health_resp.status_code, 200)
                    self.assertNotIn(TEST_SECRET, health_resp.text)

                    # Missing token -> 401 on all protected chunk routes
                    for resp in (
                        client.get("/chunks"),
                        client.post(
                            "/chunks",
                            data={"chunk_id": chunk_id},
                            files={"file": (chunk_id, payload, "application/octet-stream")},
                        ),
                        client.get(f"/chunks/{chunk_id}"),
                        client.delete(f"/chunks/{chunk_id}"),
                    ):
                        self.assertEqual(resp.status_code, 401)
                        self.assertEqual(resp.headers.get("www-authenticate"), "X-Internal-Token")
                        self.assertNotIn(TEST_SECRET, resp.text)

                    # Wrong token -> 403 on all protected chunk routes
                    wrong_headers = {"X-Internal-Token": WRONG_SECRET}
                    for resp in (
                        client.get("/chunks", headers=wrong_headers),
                        client.post(
                            "/chunks",
                            headers=wrong_headers,
                            data={"chunk_id": chunk_id},
                            files={"file": (chunk_id, payload, "application/octet-stream")},
                        ),
                        client.get(f"/chunks/{chunk_id}", headers=wrong_headers),
                        client.delete(f"/chunks/{chunk_id}", headers=wrong_headers),
                    ):
                        self.assertEqual(resp.status_code, 403)
                        self.assertNotIn(TEST_SECRET, resp.text)
                        self.assertNotIn(WRONG_SECRET, resp.text)

                    # Valid token -> full CRUD round-trip succeeds
                    ok_headers = {"X-Internal-Token": TEST_SECRET}
                    post_ok = client.post(
                        "/chunks",
                        headers=ok_headers,
                        data={"chunk_id": chunk_id, "expected_checksum": sha},
                        files={"file": (chunk_id, payload, "application/octet-stream")},
                    )
                    self.assertEqual(post_ok.status_code, 200)
                    self.assertEqual(post_ok.json()["sha256"], sha)
                    self.assertEqual(client.get("/chunks", headers=ok_headers).status_code, 200)
                    self.assertEqual(client.get(f"/chunks/{chunk_id}", headers=ok_headers).content, payload)
                    self.assertEqual(client.delete(f"/chunks/{chunk_id}", headers=ok_headers).status_code, 200)
                finally:
                    client.close()


class CoordinatorInternalAuthTests(unittest.TestCase):
    def test_startup_fails_safely_when_auth_required_without_valid_secret(self):
        with self.assertRaises(RuntimeError):
            load_coordinator_module({"INTERNAL_AUTH_REQUIRED": "true"})
        with self.assertRaises(RuntimeError):
            load_coordinator_module({"INTERNAL_API_TOKEN": "   "})

    def test_coordinator_attaches_header_to_all_internal_requests(self):
        mod = load_coordinator_module({
            "INTERNAL_AUTH_REQUIRED": "true",
            "INTERNAL_API_TOKEN": TEST_SECRET,
        })
        recorded = []
        payload = b"auth-header-check"
        sha = hashlib.sha256(payload).hexdigest()
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]

        def response_fn(method, url, **kwargs):
            if url.endswith("/health"):
                return _SimpleResponse(200, json_data={"status": "healthy"})
            if method == "GET" and url.endswith("/chunks"):
                return _SimpleResponse(200, json_data={"chunks": []})
            if method == "POST" and url.endswith("/chunks"):
                return _SimpleResponse(200, json_data={"chunk_id": "k", "size": len(payload), "sha256": sha})
            return _SimpleResponse(200, content=payload)

        def stream_fn(method, url, **kwargs):
            return _SimpleResponse(200, content=payload)

        client_factory = lambda **kw: _CapturingAsyncClient(
            recorded,
            response_fn=response_fn,
            stream_fn=stream_fn,
            **kw,
        )

        # 1. Upload
        db_up = mock.MagicMock()
        db_up.query.return_value = _FakeQuery(all_result=nodes)
        with mock.patch.object(mod.httpx, "AsyncClient", side_effect=client_factory):
            asyncio.run(mod.upload_file(file=_FakeUploadFile(payload), db=db_up))

        # 2. Cleanup
        with mock.patch.object(mod.httpx, "AsyncClient", side_effect=client_factory):
            asyncio.run(mod._cleanup_stored_chunks([("http://n1:9001", "f1_0")]))

        # 3. Download
        db_dl = mock.MagicMock()
        db_dl.query.side_effect = lambda model: (
            _FakeQuery(first_result=types.SimpleNamespace(id="f1", filename="a.bin", size=len(payload)))
            if model is mod.FileMetadata
            else _FakeQuery(all_result=[types.SimpleNamespace(id="c1", chunk_number=0, size=len(payload), checksum=sha)])
            if model is mod.FileChunk
            else _FakeQuery(all_result=nodes)
            if model is mod.StorageNode
            else _FakeQuery(all_result=[types.SimpleNamespace(node_id="node-1", chunk_key="f1_0")])
        )
        with mock.patch.object(mod.httpx, "AsyncClient", side_effect=client_factory):
            resp = asyncio.run(mod.download_file("f1", db=db_dl))
            async def drain():
                async for _ in resp.body_iterator:
                    pass
            asyncio.run(drain())

        # 4. Repair inventory
        db_rep = mock.MagicMock()
        db_rep.query.side_effect = lambda model: (
            _FakeQuery(all_result=nodes)
            if model is mod.StorageNode
            else _FakeQuery(all_result=[types.SimpleNamespace(id="c1", file_id="f1", chunk_number=0, size=len(payload), checksum=sha)])
            if model is mod.FileChunk
            else _FakeQuery(all_result=[
                types.SimpleNamespace(chunk_id="c1", node_id="node-1", chunk_key="f1_0"),
                types.SimpleNamespace(chunk_id="c1", node_id="node-2", chunk_key="f1_0"),
            ])
        )
        with mock.patch.object(mod, "SessionLocal", return_value=db_rep), \
             mock.patch.object(mod.httpx, "AsyncClient", side_effect=client_factory):
            asyncio.run(mod.run_repair_cycle_once(replication_factor=2))

        # 5. Orphan GC listing
        with mock.patch.object(mod, "SessionLocal", return_value=db_rep), \
             mock.patch.object(mod.httpx, "AsyncClient", side_effect=client_factory):
            asyncio.run(mod.run_orphan_chunk_gc_once(dry_run=True))

        # 6. On-demand health check
        db_h = mock.MagicMock()
        db_h.query.return_value = _FakeQuery(all_result=nodes)
        with mock.patch.object(mod.httpx, "AsyncClient", side_effect=client_factory):
            asyncio.run(mod.check_nodes_health(db=db_h))

        self.assertGreaterEqual(len(recorded), 9)
        for method, url, headers in recorded:
            self.assertEqual(
                headers.get("X-Internal-Token"),
                TEST_SECRET,
                f"Missing/wrong auth header on {method} {url}",
            )

    def test_upload_failure_never_exposes_secret_in_response_or_logs(self):
        mod = load_coordinator_module({
            "INTERNAL_AUTH_REQUIRED": "true",
            "INTERNAL_API_TOKEN": TEST_SECRET,
        })
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=nodes)

        def response_fn(method, url, **kwargs):
            if method == "POST":
                return _SimpleResponse(403, text="Invalid internal authentication token")
            return _SimpleResponse(200)

        with mock.patch.object(
            mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _CapturingAsyncClient([], response_fn=response_fn, **kw),
        ), self.assertLogs(mod.logger.name, level=logging.ERROR) as captured:
            with self.assertRaises(HTTPException) as ctx:
                asyncio.run(mod.upload_file(file=_FakeUploadFile(b"data"), db=db))

        self.assertEqual(ctx.exception.status_code, 502)
        self.assertNotIn(TEST_SECRET, ctx.exception.detail)
        joined_logs = "\n".join(captured.output)
        self.assertNotIn(TEST_SECRET, joined_logs)

    def test_end_to_end_upload_download_repair_with_real_storage_node_apps(self):
        with tempfile.TemporaryDirectory(prefix="dfs_auth_e2e_") as tmp:
            dir1 = Path(tmp) / "n1"
            dir2 = Path(tmp) / "n2"
            n1_mod = load_storage_node_module("e2e_n1", {
                "NODE_ID": "node-1",
                "CHUNK_DIR": str(dir1),
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_SECRET,
            })
            n2_mod = load_storage_node_module("e2e_n2", {
                "NODE_ID": "node-2",
                "CHUNK_DIR": str(dir2),
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_SECRET,
            })
            # Explicitly override get_chunk_dir so requests never fall back to
            # DEFAULT_CHUNK_DIR even after load_storage_node_module exits env patch.
            n1_mod.app.dependency_overrides[n1_mod.get_chunk_dir] = lambda: dir1
            n2_mod.app.dependency_overrides[n2_mod.get_chunk_dir] = lambda: dir2
            coord_mod = load_coordinator_module({
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_SECRET,
            })

            t1 = httpx.ASGITransport(app=n1_mod.app)
            t2 = httpx.ASGITransport(app=n2_mod.app)

            async def route_handler(request: httpx.Request) -> httpx.Response:
                if request.url.port == 9001:
                    return await t1.handle_async_request(request)
                return await t2.handle_async_request(request)

            transport = httpx.MockTransport(route_handler)
            real_client_cls = httpx.AsyncClient

            def patched_client(**kwargs):
                return real_client_cls(transport=transport, **kwargs)

            nodes = [_node("node-1", "http://node-1:9001"), _node("node-2", "http://node-2:9002")]
            payload = b"authenticated-end-to-end-data" * 50
            sha = hashlib.sha256(payload).hexdigest()

            # Upload with valid shared token succeeds onto both isolated temp dirs
            db_up = mock.MagicMock()
            db_up.query.return_value = _FakeQuery(all_result=nodes)
            with mock.patch.object(coord_mod.httpx, "AsyncClient", side_effect=patched_client):
                up = asyncio.run(coord_mod.upload_file(file=_FakeUploadFile(payload, "e2e.bin"), db=db_up))
            file_id = up["file_id"]
            chunk_key = f"{file_id}_0"
            self.assertTrue((dir1 / chunk_key).is_file())
            self.assertTrue((dir2 / chunk_key).is_file())

            # Download with valid shared token succeeds
            db_dl = mock.MagicMock()
            db_dl.query.side_effect = lambda model: (
                _FakeQuery(first_result=types.SimpleNamespace(id=file_id, filename="e2e.bin", size=len(payload)))
                if model is coord_mod.FileMetadata
                else _FakeQuery(all_result=[types.SimpleNamespace(id="c1", chunk_number=0, size=len(payload), checksum=sha)])
                if model is coord_mod.FileChunk
                else _FakeQuery(all_result=nodes)
                if model is coord_mod.StorageNode
                else _FakeQuery(all_result=[
                    types.SimpleNamespace(node_id="node-1", chunk_key=chunk_key),
                    types.SimpleNamespace(node_id="node-2", chunk_key=chunk_key),
                ])
            )
            with mock.patch.object(coord_mod.httpx, "AsyncClient", side_effect=patched_client):
                dl_resp = asyncio.run(coord_mod.download_file(file_id, db=db_dl))
                async def collect():
                    out = b""
                    async for part in dl_resp.body_iterator:
                        out += part
                    return out
                downloaded = asyncio.run(collect())
            self.assertEqual(downloaded, payload)

            # Remove node-2 chunk and verify authenticated repair restores it
            (dir2 / chunk_key).unlink()
            db_rep = mock.MagicMock()
            db_rep.query.side_effect = lambda model: (
                _FakeQuery(all_result=nodes)
                if model is coord_mod.StorageNode
                else _FakeQuery(all_result=[types.SimpleNamespace(id="c1", file_id=file_id, chunk_number=0, size=len(payload), checksum=sha)])
                if model is coord_mod.FileChunk
                else _FakeQuery(all_result=[types.SimpleNamespace(chunk_id="c1", node_id="node-1", chunk_key=chunk_key)])
            )
            with mock.patch.object(coord_mod, "SessionLocal", return_value=db_rep), \
                 mock.patch.object(coord_mod, "_record_repaired_replica", return_value=True), \
                 mock.patch.object(coord_mod.httpx, "AsyncClient", side_effect=patched_client):
                summary = asyncio.run(coord_mod.run_repair_cycle_once(replication_factor=2))
            self.assertEqual(summary["chunks_repaired"], 1)
            self.assertEqual(summary["replicas_created"], 1)
            self.assertEqual((dir2 / chunk_key).read_bytes(), payload)


if __name__ == "__main__":
    unittest.main()
