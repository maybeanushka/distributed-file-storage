import importlib.util
import os
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import httpx
from fastapi.testclient import TestClient
from sqlalchemy.orm import declarative_base

REPO_ROOT = Path(__file__).resolve().parent.parent
COORDINATOR_DIR = REPO_ROOT / "coordinator"
COORDINATOR_MAIN_FILE = COORDINATOR_DIR / "app" / "main.py"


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

    env_keys = ("CORS_ORIGINS", "INTERNAL_AUTH_REQUIRED", "INTERNAL_API_TOKEN", "LOG_LEVEL")
    clean_env = {k: v for k, v in os.environ.items() if k not in env_keys}
    if env_overrides:
        clean_env.update(env_overrides)

    try:
        with mock.patch.dict(os.environ, clean_env, clear=True):
            spec = importlib.util.spec_from_file_location(
                "coordinator_cors_isolated",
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


class _FakeQuery:
    def __init__(self, rows):
        self._rows = list(rows)

    def filter(self, *args, **kwargs):
        return self

    def order_by(self, *args, **kwargs):
        return self

    def all(self):
        return list(self._rows)

    def first(self):
        return self._rows[0] if self._rows else None


class _FakeDownloadClient:
    def __init__(self, payload: bytes):
        self._payload = payload

    def stream(self, method: str, url: str):
        payload = self._payload

        class _StreamCtx:
            status_code = 200

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def aiter_bytes(self):
                yield payload

        return _StreamCtx()

    async def aclose(self):
        return None


class TestCorsConfiguration(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()
        self.client = TestClient(self.mod.app)

    def tearDown(self):
        self.mod.app.dependency_overrides.clear()

    def test_allowed_default_localhost_origins(self):
        for origin in ("http://localhost:3000", "http://127.0.0.1:3000"):
            with self.subTest(origin=origin):
                resp = self.client.get("/health/live", headers={"Origin": origin})
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.headers.get("access-control-allow-origin"), origin)
                self.assertIsNone(resp.headers.get("access-control-allow-credentials"))

    def test_custom_comma_separated_cors_origins(self):
        mod = load_coordinator_module(
            env_overrides={
                "CORS_ORIGINS": " http://localhost:4100/ , https://dfs.example.com, http://localhost:4100 "
            }
        )
        self.assertEqual(
            mod.app.state.cors_origins,
            ["http://localhost:4100", "https://dfs.example.com"],
        )
        client = TestClient(mod.app)

        ok = client.get("/health/live", headers={"Origin": "https://dfs.example.com"})
        self.assertEqual(
            ok.headers.get("access-control-allow-origin"), "https://dfs.example.com"
        )
        denied = client.get("/health/live", headers={"Origin": "http://localhost:3000"})
        self.assertIsNone(denied.headers.get("access-control-allow-origin"))

    def test_invalid_cors_origins_rejected(self):
        for bad_value in ("*", "http://localhost:3000,*", "ftp://localhost:3000", "http://localhost:3000/app"):
            with self.subTest(cors_origins=bad_value):
                with self.assertRaises(ValueError):
                    load_coordinator_module(env_overrides={"CORS_ORIGINS": bad_value})

    def test_unconfigured_origin_rejected(self):
        bad_origin = "https://evil.example.com"

        actual = self.client.get("/health/live", headers={"Origin": bad_origin})
        self.assertEqual(actual.status_code, 200)
        self.assertIsNone(actual.headers.get("access-control-allow-origin"))

        preflight = self.client.options(
            "/files",
            headers={
                "Origin": bad_origin,
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "Content-Type",
            },
        )
        self.assertEqual(preflight.status_code, 400)
        self.assertIsNone(preflight.headers.get("access-control-allow-origin"))

    def test_preflight_upload_and_delete(self):
        origin = "http://localhost:3000"

        upload_preflight = self.client.options(
            "/files",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "Content-Type, X-Request-ID",
            },
        )
        self.assertEqual(upload_preflight.status_code, 200)
        self.assertEqual(upload_preflight.headers.get("access-control-allow-origin"), origin)
        allow_methods = {
            m.strip()
            for m in upload_preflight.headers.get("access-control-allow-methods", "").split(",")
        }
        self.assertTrue({"GET", "POST", "DELETE", "OPTIONS"}.issubset(allow_methods))
        allow_headers = {
            h.strip().lower()
            for h in upload_preflight.headers.get("access-control-allow-headers", "").split(",")
        }
        self.assertIn("content-type", allow_headers)
        self.assertIn("x-request-id", allow_headers)
        self.assertNotIn("x-internal-token", allow_headers)
        self.assertTrue(upload_preflight.headers.get("x-request-id"))

        delete_preflight = self.client.options(
            "/files/file-123",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "DELETE",
                "Access-Control-Request-Headers": "X-Request-ID",
            },
        )
        self.assertEqual(delete_preflight.status_code, 200)
        self.assertEqual(delete_preflight.headers.get("access-control-allow-origin"), origin)
        self.assertTrue(delete_preflight.headers.get("x-request-id"))

        token_preflight = self.client.options(
            "/files",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "X-Internal-Token",
            },
        )
        self.assertEqual(token_preflight.status_code, 400)

    def test_exposed_headers_and_cors_on_download(self):
        origin = "http://localhost:3000"
        payload = b"hello cors"
        import hashlib

        checksum = hashlib.sha256(payload).hexdigest()
        meta = self.mod.FileMetadata(
            id="f-dl",
            filename="hello.txt",
            size=len(payload),
            node_id="node-1",
            status="active",
        )
        chunk = self.mod.FileChunk(
            id="c-1",
            file_id="f-dl",
            chunk_number=0,
            size=len(payload),
            checksum=checksum,
        )
        node = self.mod.StorageNode(id="node-1", url="http://n1:9001", status="active")
        replica = self.mod.ChunkReplica(
            id=1, chunk_id="c-1", node_id="node-1", chunk_key="f-dl_0"
        )

        db = mock.MagicMock()

        def query_side_effect(model):
            if model is self.mod.FileMetadata:
                return _FakeQuery([meta])
            if model is self.mod.FileChunk:
                return _FakeQuery([chunk])
            if model is self.mod.StorageNode:
                return _FakeQuery([node])
            if model is self.mod.ChunkReplica:
                return _FakeQuery([replica])
            return _FakeQuery([])

        db.query.side_effect = query_side_effect
        self.mod.app.dependency_overrides[self.mod.get_db] = lambda: (yield db)

        with mock.patch.object(
            self.mod,
            "_internal_async_client",
            return_value=_FakeDownloadClient(payload),
        ):
            resp = self.client.get(
                "/files/f-dl",
                headers={"Origin": origin, "X-Request-ID": "req-cors-dl-1"},
            )

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.content, payload)
        self.assertEqual(resp.headers.get("access-control-allow-origin"), origin)
        exposed = {
            h.strip().lower()
            for h in resp.headers.get("access-control-expose-headers", "").split(",")
        }
        self.assertIn("content-disposition", exposed)
        self.assertIn("x-request-id", exposed)
        self.assertNotIn("x-internal-token", exposed)
        self.assertEqual(resp.headers.get("x-request-id"), "req-cors-dl-1")
        self.assertIn("hello.txt", resp.headers.get("content-disposition", ""))

    def test_cors_headers_on_error_and_early_413_responses(self):
        origin = "http://127.0.0.1:3000"

        db = mock.MagicMock()
        db.query.return_value = _FakeQuery([])
        self.mod.app.dependency_overrides[self.mod.get_db] = lambda: (yield db)

        not_found = self.client.get("/files/does-not-exist", headers={"Origin": origin})
        self.assertEqual(not_found.status_code, 404)
        self.assertEqual(not_found.headers.get("access-control-allow-origin"), origin)
        self.assertTrue(not_found.headers.get("x-request-id"))

        # Early 413 rejection inside UploadRequestSizeLimitMiddleware
        self.mod.app.state.max_file_size = 16
        oversized = self.client.post(
            "/files",
            headers={
                "Origin": origin,
                "Content-Type": "multipart/form-data; boundary=abc",
                "Content-Length": str(5 * 1024 * 1024),
            },
            content=b"",
        )
        self.assertEqual(oversized.status_code, 413)
        self.assertEqual(oversized.headers.get("access-control-allow-origin"), origin)
        exposed = {
            h.strip().lower()
            for h in oversized.headers.get("access-control-expose-headers", "").split(",")
        }
        self.assertIn("content-disposition", exposed)
        self.assertIn("x-request-id", exposed)
        self.assertTrue(oversized.headers.get("x-request-id"))


class TestListFilesUploadedAt(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()
        self.client = TestClient(self.mod.app)

    def tearDown(self):
        self.mod.app.dependency_overrides.clear()

    def test_list_files_includes_iso_uploaded_at_and_filters_active_only(self):
        naive_utc = datetime(2026, 12, 25, 6, 30, 15)
        aware_ist = datetime(
            2026, 12, 25, 12, 0, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))
        )

        f1 = self.mod.FileMetadata(
            id="f1",
            filename="report.pdf",
            size=4096,
            node_id="node-1",
            status="active",
            uploaded_at=naive_utc,
        )
        f2 = self.mod.FileMetadata(
            id="f2",
            filename="notes.txt",
            size=128,
            node_id="node-2",
            status="active",
            uploaded_at=aware_ist,
        )
        f3 = self.mod.FileMetadata(
            id="f3",
            filename="legacy.bin",
            size=10,
            node_id="node-1",
            status="active",
            uploaded_at=None,
        )
        f_deleting = self.mod.FileMetadata(
            id="f4",
            filename="removing.bin",
            size=99,
            node_id="node-1",
            status="deleting",
            uploaded_at=naive_utc,
        )

        db = mock.MagicMock()
        db.query.return_value = _FakeQuery([f1, f2, f3, f_deleting])
        self.mod.app.dependency_overrides[self.mod.get_db] = lambda: (yield db)

        resp = self.client.get("/files", headers={"Origin": "http://localhost:3000"})
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(
            resp.headers.get("access-control-allow-origin"), "http://localhost:3000"
        )
        data = resp.json()
        self.assertEqual(
            data,
            [
                {
                    "file_id": "f1",
                    "filename": "report.pdf",
                    "size": 4096,
                    "node_id": "node-1",
                    "uploaded_at": "2026-12-25T06:30:15Z",
                },
                {
                    "file_id": "f2",
                    "filename": "notes.txt",
                    "size": 128,
                    "node_id": "node-2",
                    "uploaded_at": "2026-12-25T06:30:00Z",
                },
                {
                    "file_id": "f3",
                    "filename": "legacy.bin",
                    "size": 10,
                    "node_id": "node-1",
                    "uploaded_at": None,
                },
            ],
        )


if __name__ == "__main__":
    unittest.main()
