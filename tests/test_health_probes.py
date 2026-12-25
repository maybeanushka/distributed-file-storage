import asyncio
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
from fastapi.testclient import TestClient
from sqlalchemy.orm import declarative_base

REPO_ROOT = Path(__file__).resolve().parent.parent
COORDINATOR_DIR = REPO_ROOT / "coordinator"
COORDINATOR_MAIN_FILE = COORDINATOR_DIR / "app" / "main.py"
STORAGE_NODE_MAIN_FILE = REPO_ROOT / "storage-node" / "app" / "main.py"

TEST_SECRET = "probe-test-secret-do-not-expose"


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

    env_keys = ("INTERNAL_AUTH_REQUIRED", "INTERNAL_API_TOKEN", "LOG_LEVEL")
    clean_env = {k: v for k, v in os.environ.items() if k not in env_keys}
    if env_overrides:
        clean_env.update(env_overrides)

    try:
        with mock.patch.dict(os.environ, clean_env, clear=True):
            spec = importlib.util.spec_from_file_location(
                "coordinator_probes_isolated",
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


def load_storage_node_module(label: str, chunk_dir: Path, env_overrides=None):
    env_keys = ("NODE_ID", "CHUNK_DIR", "INTERNAL_AUTH_REQUIRED", "INTERNAL_API_TOKEN", "LOG_LEVEL")
    clean_env = {k: v for k, v in os.environ.items() if k not in env_keys}
    clean_env.update({"NODE_ID": label, "CHUNK_DIR": str(chunk_dir)})
    if env_overrides:
        clean_env.update(env_overrides)

    with mock.patch.dict(os.environ, clean_env, clear=True):
        spec = importlib.util.spec_from_file_location(
            f"storage_node_probe_{label.replace('-', '_')}",
            STORAGE_NODE_MAIN_FILE,
        )
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Could not load module from {STORAGE_NODE_MAIN_FILE}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.app.dependency_overrides[module.get_chunk_dir] = lambda: chunk_dir
        return module


class _FakeQuery:
    def __init__(self, all_result=None):
        self._all_result = all_result if all_result is not None else []

    def all(self):
        return list(self._all_result)


class _FakeResponse:
    def __init__(self, status_code=200):
        self.status_code = status_code


class _FakeAsyncClient:
    def __init__(self, handler, **kwargs):
        self.handler = handler

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def get(self, url, **kwargs):
        return await self.handler(url, **kwargs)


class _StopLoop(BaseException):
    pass


def _node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


class CoordinatorHealthProbeTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module({
            "INTERNAL_AUTH_REQUIRED": "true",
            "INTERNAL_API_TOKEN": TEST_SECRET,
        })
        self.client = TestClient(self.mod.app)
        self.addCleanup(self.client.close)
        self.addCleanup(self.mod.app.dependency_overrides.clear)

    def test_liveness_and_legacy_health_succeed_without_database(self):
        with mock.patch.object(self.mod, "SessionLocal", side_effect=AssertionError("DB must not be called")):
            live = self.client.get("/health/live")
            legacy = self.client.get("/health")

        self.assertEqual(live.status_code, 200)
        self.assertEqual(live.json(), {"service": "coordinator", "status": "alive"})
        self.assertEqual(legacy.status_code, 200)
        self.assertEqual(legacy.json(), {"status": "healthy"})

    def test_readiness_succeeds_with_healthy_database(self):
        db = mock.MagicMock()
        scalar_result = mock.MagicMock()
        scalar_result.scalar.return_value = 1
        db.execute.return_value = scalar_result

        with mock.patch.object(self.mod, "SessionLocal", return_value=db):
            resp = self.client.get("/health/ready")

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(
            resp.json(),
            {
                "service": "coordinator",
                "status": "ready",
                "checks": {"database": "ok", "config": "ok"},
            },
        )
        db.close.assert_called_once()

    def test_readiness_returns_503_when_database_unavailable_without_leaking_secrets(self):
        db = mock.MagicMock()
        db.execute.side_effect = RuntimeError(f"postgresql://user:secret@host/db {TEST_SECRET}")

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             self.assertLogs(self.mod.logger.name, level=logging.WARNING) as logs:
            resp = self.client.get("/health/ready")

        self.assertEqual(resp.status_code, 503)
        self.assertEqual(
            resp.json(),
            {
                "service": "coordinator",
                "status": "not_ready",
                "checks": {"database": "unavailable", "config": "ok"},
            },
        )
        self.assertNotIn("secret", resp.text)
        self.assertNotIn(TEST_SECRET, resp.text)
        self.assertNotIn("postgresql://", resp.text)
        db.rollback.assert_called_once()
        db.close.assert_called_once()
        self.assertTrue(any("readiness_check_failed" in str(r.__dict__) for r in logs.records))

    def test_readiness_returns_503_on_invalid_auth_config(self):
        self.mod.app.state.internal_auth_required = True
        self.mod.app.state.internal_api_token = None
        db = mock.MagicMock()
        scalar_result = mock.MagicMock()
        scalar_result.scalar.return_value = 1
        db.execute.return_value = scalar_result

        with mock.patch.object(self.mod, "SessionLocal", return_value=db):
            resp = self.client.get("/health/ready")

        self.assertEqual(resp.status_code, 503)
        self.assertEqual(
            resp.json(),
            {
                "service": "coordinator",
                "status": "not_ready",
                "checks": {"database": "ok", "config": "invalid"},
            },
        )

    def test_health_monitoring_distinguishes_ready_unready_and_unavailable_nodes(self):
        n_ready = _node("node-1", "http://n1:9001/", status="inactive")
        n_unready = _node("node-2", "http://n2:9002", status="active")
        n_down = _node("node-3", "http://n3:9003", status="active")
        nodes = [n_ready, n_unready, n_down]
        probed_urls = []

        async def handler(url, **kwargs):
            probed_urls.append(url)
            if "n1:9001" in url:
                return _FakeResponse(status_code=200)
            if "n2:9002" in url:
                return _FakeResponse(status_code=503)
            raise httpx.ConnectError("connection refused")

        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=nodes)
        self.mod.app.dependency_overrides[self.mod.get_db] = lambda: (yield db)

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(handler, **kw),
        ):
            resp = self.client.get("/nodes/health")

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(
            probed_urls,
            [
                "http://n1:9001/health/ready",
                "http://n2:9002/health/ready",
                "http://n3:9003/health/ready",
            ],
        )
        self.assertEqual(
            resp.json(),
            [
                {"node": "node-1", "status": "active", "state": "ready"},
                {"node": "node-2", "status": "inactive", "state": "unready"},
                {"node": "node-3", "status": "inactive", "state": "unavailable"},
            ],
        )
        self.assertEqual(n_ready.status, "active")
        self.assertEqual(n_unready.status, "inactive")
        self.assertEqual(n_down.status, "inactive")
        db.commit.assert_called_once()

        # Verify background health_check_loop logs probe_state distinctions too
        n_unready.status = "active"
        db_loop = mock.MagicMock()
        db_loop.query.return_value = _FakeQuery(all_result=[n_unready])

        async def stop_sleep(_seconds):
            raise _StopLoop()

        with mock.patch.object(self.mod, "SessionLocal", return_value=db_loop), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(handler, **kw),
             ), mock.patch.object(self.mod.asyncio, "sleep", side_effect=stop_sleep), \
             self.assertLogs(self.mod.logger.name, level=logging.WARNING) as logs:
            with self.assertRaises(_StopLoop):
                asyncio.run(self.mod.health_check_loop())

        self.assertEqual(n_unready.status, "inactive")
        self.assertTrue(any("unready" in rec.getMessage() for rec in logs.records))
        db_loop.close.assert_called_once()


class StorageNodeHealthProbeTests(unittest.TestCase):
    def test_liveness_succeeds_without_storage_dir(self):
        with tempfile.TemporaryDirectory(prefix="dfs_node_live_") as tmp:
            missing_dir = Path(tmp) / "does_not_exist"
            mod = load_storage_node_module("node-live", missing_dir)
            client = TestClient(mod.app)
            self.addCleanup(client.close)

            resp = client.get("/health/live")
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(
                resp.json(),
                {"service": "storage-node", "node_id": "node-live", "status": "alive"},
            )
            self.assertFalse(missing_dir.exists())

    def test_readiness_succeeds_with_writable_dir_and_preserves_existing_chunk(self):
        with tempfile.TemporaryDirectory(prefix="dfs_node_ready_") as tmp:
            chunk_dir = Path(tmp) / "chunks"
            chunk_dir.mkdir()
            existing_chunk = chunk_dir / "aaaaaaaa_0"
            existing_chunk.write_bytes(b"existing-data")

            mod = load_storage_node_module("node-ready", chunk_dir, {
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_SECRET,
            })
            client = TestClient(mod.app)
            self.addCleanup(client.close)

            ready = client.get("/health/ready")
            self.assertEqual(ready.status_code, 200)
            self.assertEqual(
                ready.json(),
                {
                    "service": "storage-node",
                    "node_id": "node-ready",
                    "status": "ready",
                    "checks": {"storage": "ok", "auth": "ok"},
                },
            )
            self.assertNotIn(TEST_SECRET, ready.text)
            # Legacy /health stays backward-compatible
            legacy = client.get("/health")
            self.assertEqual(legacy.status_code, 200)
            self.assertEqual(legacy.json(), {"status": "healthy", "node_id": "node-ready"})
            # No leftover probe files and existing chunk untouched
            self.assertEqual(list(chunk_dir.glob(".health_probe.*")), [])
            self.assertEqual(existing_chunk.read_bytes(), b"existing-data")

    def test_readiness_fails_on_missing_or_unwritable_dir_without_leaking_path(self):
        with tempfile.TemporaryDirectory(prefix="dfs_node_unready_") as tmp:
            missing_dir = Path(tmp) / "missing_secret_dir_name"
            mod = load_storage_node_module("node-unready", missing_dir)
            client = TestClient(mod.app)
            self.addCleanup(client.close)

            with self.assertLogs(mod.logger.name, level=logging.WARNING):
                resp_missing = client.get("/health/ready")
            self.assertEqual(resp_missing.status_code, 503)
            self.assertEqual(
                resp_missing.json(),
                {
                    "service": "storage-node",
                    "node_id": "node-unready",
                    "status": "not_ready",
                    "checks": {"storage": "unavailable", "auth": "ok"},
                },
            )
            self.assertNotIn("missing_secret_dir_name", resp_missing.text)
            self.assertFalse(missing_dir.exists())

            # Existing dir but unwritable probe creation -> 503
            real_dir = Path(tmp) / "real_chunks"
            real_dir.mkdir()
            mod.app.dependency_overrides[mod.get_chunk_dir] = lambda: real_dir
            with mock.patch.object(mod.tempfile, "mkstemp", side_effect=PermissionError("denied")), \
                 self.assertLogs(mod.logger.name, level=logging.WARNING):
                resp_ro = client.get("/health/ready")
            self.assertEqual(resp_ro.status_code, 503)
            self.assertEqual(resp_ro.json()["checks"]["storage"], "unavailable")

    def test_readiness_fails_on_invalid_auth_config(self):
        with tempfile.TemporaryDirectory(prefix="dfs_node_badauth_") as tmp:
            chunk_dir = Path(tmp) / "chunks"
            chunk_dir.mkdir()
            mod = load_storage_node_module("node-badauth", chunk_dir)
            mod.app.state.internal_auth_required = True
            mod.app.state.internal_api_token = None
            client = TestClient(mod.app)
            self.addCleanup(client.close)

            with self.assertLogs(mod.logger.name, level=logging.WARNING):
                ready = client.get("/health/ready")
                legacy = client.get("/health")
            self.assertEqual(ready.status_code, 503)
            self.assertEqual(
                ready.json(),
                {
                    "service": "storage-node",
                    "node_id": "node-badauth",
                    "status": "not_ready",
                    "checks": {"storage": "ok", "auth": "invalid"},
                },
            )
            self.assertEqual(legacy.status_code, 503)


if __name__ == "__main__":
    unittest.main()
