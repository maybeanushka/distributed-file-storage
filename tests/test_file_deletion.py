import asyncio
import importlib.util
import os
import sys
import types
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

import httpx
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy.orm import declarative_base

REPO_ROOT = Path(__file__).resolve().parent.parent
COORDINATOR_DIR = REPO_ROOT / "coordinator"
COORDINATOR_MAIN_FILE = COORDINATOR_DIR / "app" / "main.py"

TEST_SECRET = "del-test-secret-xyz"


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
                "coordinator_delete_isolated",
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


class _InMemoryDB:
    """Tiny isolated metadata store supporting real deletion state transitions."""

    def __init__(self, files, chunks, replicas, nodes):
        self.files = {f.id: f for f in files}
        self.chunks = {c.id: c for c in chunks}
        self.replicas = {r.id: r for r in replicas}
        self.nodes = {n.id: n for n in nodes}

    def make_session(self, mod):
        store = self
        events = []

        class _Query:
            def __init__(self, model):
                self.model = model
                self._items = None

            def _base(self):
                if self.model is mod.FileMetadata:
                    return list(store.files.values())
                if self.model is mod.FileChunk:
                    return list(store.chunks.values())
                if self.model is mod.ChunkReplica:
                    return list(store.replicas.values())
                if self.model is mod.StorageNode:
                    return list(store.nodes.values())
                raise AssertionError(f"Unexpected model {self.model}")

            def filter(self, *exprs):
                # Lightweight expression matching for our exact isolated test cases.
                items = self._items if self._items is not None else self._base()
                for expr in exprs:
                    sql_str = str(expr)
                    compiled = expr.compile()
                    params = compiled.params
                    if "files.id =" in sql_str:
                        val = next(iter(params.values()))
                        items = [x for x in items if x.id == val]
                    elif "files.status =" in sql_str:
                        val = next(iter(params.values()))
                        items = [x for x in items if getattr(x, "status", "active") == val]
                    elif "file_chunks.file_id =" in sql_str:
                        val = next(iter(params.values()))
                        items = [x for x in items if x.file_id == val]
                    elif "file_chunks.id =" in sql_str:
                        val = next(iter(params.values()))
                        items = [x for x in items if x.id == val]
                    elif "file_chunks.id >" in sql_str:
                        val = next(iter(params.values()))
                        items = [x for x in items if x.id > val]
                    elif "chunk_replicas.chunk_id IN" in sql_str and "NOT (" not in sql_str:
                        vals = set(next(iter(params.values())))
                        items = [x for x in items if x.chunk_id in vals]
                    elif "chunk_replicas.chunk_key IN" in sql_str:
                        vals = list(params.values())
                        keys = set(vals[0])
                        excluded_cids = set(vals[1]) if len(vals) > 1 else set()
                        items = [
                            x for x in items
                            if x.chunk_key in keys and x.chunk_id not in excluded_cids
                        ]
                    elif "chunk_replicas.id =" in sql_str:
                        val = next(iter(params.values()))
                        items = [x for x in items if x.id == val]
                    elif "chunk_replicas.chunk_id =" in sql_str and "chunk_replicas.node_id =" in sql_str:
                        cid, nid = list(params.values())[:2]
                        items = [x for x in items if x.chunk_id == cid and x.node_id == nid]
                self._items = items
                return self

            def order_by(self, *args):
                return self

            def limit(self, n):
                items = self._items if self._items is not None else self._base()
                self._items = items[:n]
                return self

            def all(self):
                return list(self._items if self._items is not None else self._base())

            def first(self):
                items = self._items if self._items is not None else self._base()
                return items[0] if items else None

        session = mock.MagicMock()
        session.events = events
        session.query.side_effect = lambda model: _Query(model)
        session.get_bind.return_value = mock.MagicMock(dialect=mock.MagicMock(name="sqlite"))

        def _delete(obj):
            if obj in store.files.values():
                store.files.pop(obj.id, None)
                removed_cids = [cid for cid, c in store.chunks.items() if c.file_id == obj.id]
                for cid in removed_cids:
                    store.chunks.pop(cid, None)
                removed_rids = [rid for rid, r in store.replicas.items() if r.chunk_id in removed_cids]
                for rid in removed_rids:
                    store.replicas.pop(rid, None)
            elif obj in store.replicas.values():
                store.replicas.pop(obj.id, None)

        session.delete.side_effect = _delete
        session.add.side_effect = lambda obj: store.replicas.__setitem__(len(store.replicas) + 100, obj)
        return session


class _FakeDeleteClient:
    def __init__(self, handler, recorded_requests, headers=None, **kwargs):
        self.handler = handler
        self.recorded_requests = recorded_requests
        self.headers = dict(headers or {})

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def delete(self, url, **kwargs):
        self.recorded_requests.append(("DELETE", url, dict(self.headers)))
        return await self.handler(url, **kwargs)


class _FakeResp:
    def __init__(self, status_code=200):
        self.status_code = status_code


def _file(file_id, status="active", size=20):
    return types.SimpleNamespace(id=file_id, filename=f"{file_id}.bin", size=size, node_id="node-1", status=status)


def _chunk(chunk_id, file_id, chunk_number, size=10, checksum="a" * 64):
    return types.SimpleNamespace(id=chunk_id, file_id=file_id, chunk_number=chunk_number, size=size, checksum=checksum)


def _replica(rid, chunk_id, node_id, chunk_key):
    return types.SimpleNamespace(id=rid, chunk_id=chunk_id, node_id=node_id, chunk_key=chunk_key)


def _node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


class SafeFileDeletionTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module({
            "INTERNAL_AUTH_REQUIRED": "true",
            "INTERNAL_API_TOKEN": TEST_SECRET,
        })
        self.client = TestClient(self.mod.app)
        self.addCleanup(self.client.close)
        self.addCleanup(self.mod.app.dependency_overrides.clear)

    def _make_sample_store(self):
        return _InMemoryDB(
            files=[_file("f1", size=20), _file("f2", size=10)],
            chunks=[
                _chunk("c1", "f1", 0, size=10),
                _chunk("c2", "f1", 1, size=10),
                _chunk("c3", "f2", 0, size=10),
            ],
            replicas=[
                _replica(1, "c1", "node-1", "f1_0"),
                _replica(2, "c1", "node-2", "f1_0"),
                _replica(3, "c2", "node-1", "f1_1"),
                _replica(4, "c2", "node-2", "f1_1"),
                _replica(5, "c3", "node-1", "f2_0"),
                _replica(6, "c3", "node-2", "f2_0"),
            ],
            nodes=[
                _node("node-1", "http://n1:9001"),
                _node("node-2", "http://n2:9002"),
            ],
        )

    def test_delete_multi_chunk_file_sends_auth_and_request_id_and_preserves_other_files(self):
        store = self._make_sample_store()
        recorded = []

        async def handler(url, **kwargs):
            return _FakeResp(200)

        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: store.make_session(self.mod)), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeDeleteClient(handler, recorded, **kw),
             ):
            resp = self.client.delete("/files/f1", headers={"X-Request-ID": "del-corr-01"})

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json(), {"file_id": "f1", "status": "deleted", "replicas_deleted": 4})
        self.assertEqual(len(recorded), 4)
        for method, url, headers in recorded:
            self.assertEqual(method, "DELETE")
            self.assertIn("f1_", url)
            self.assertNotIn("f2_", url)
            self.assertEqual(headers.get("X-Internal-Token"), TEST_SECRET)
            self.assertEqual(headers.get("X-Request-ID"), "del-corr-01")

        # f1 gone, f2 completely untouched
        self.assertNotIn("f1", store.files)
        self.assertIn("f2", store.files)
        self.assertEqual(set(store.chunks.keys()), {"c3"})
        self.assertEqual({r.chunk_key for r in store.replicas.values()}, {"f2_0"})

        # Repeated DELETE is safely idempotent (404)
        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: store.make_session(self.mod)):
            again = self.client.delete("/files/f1")
        self.assertEqual(again.status_code, 404)

    def test_delete_missing_file_returns_404(self):
        store = self._make_sample_store()
        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: store.make_session(self.mod)):
            resp = self.client.delete("/files/does-not-exist")
        self.assertEqual(resp.status_code, 404)

    def test_delete_treats_already_missing_physical_chunk_as_deleted(self):
        store = self._make_sample_store()
        recorded = []

        async def handler(url, **kwargs):
            return _FakeResp(404 if "f1_0" in url else 200)

        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: store.make_session(self.mod)), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeDeleteClient(handler, recorded, **kw),
             ):
            resp = self.client.delete("/files/f1")

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["replicas_deleted"], 4)
        self.assertNotIn("f1", store.files)

    def test_partial_failure_keeps_tombstone_blocks_download_and_retry_completes(self):
        store = self._make_sample_store()
        recorded = []
        node2_down = {"flag": True}

        async def handler(url, **kwargs):
            if node2_down["flag"] and "n2:9002" in url:
                raise httpx.ConnectError("node-2 offline")
            return _FakeResp(200)

        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: store.make_session(self.mod)), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeDeleteClient(handler, recorded, **kw),
             ):
            first = self.client.delete("/files/f1")

        self.assertEqual(first.status_code, 502)
        self.assertIn("f1", store.files)
        self.assertEqual(store.files["f1"].status, "deleting")
        # node-1 replicas removed; node-2 replicas retained for retry
        self.assertEqual({(r.node_id, r.chunk_key) for r in store.replicas.values() if r.chunk_key.startswith("f1_")}, {
            ("node-2", "f1_0"),
            ("node-2", "f1_1"),
        })

        # Download & list_files must NOT serve the deleting file
        dl_session = store.make_session(self.mod)
        self.mod.app.dependency_overrides[self.mod.get_db] = lambda: (yield dl_session)
        self.assertEqual(self.client.get("/files/f1").status_code, 404)
        listed = self.client.get("/files").json()
        self.assertEqual([f["file_id"] for f in listed], ["f2"])

        # Node-2 recovers -> retry deletes ONLY the 2 remaining replicas and finalizes
        recorded.clear()
        node2_down["flag"] = False
        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: store.make_session(self.mod)), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeDeleteClient(handler, recorded, **kw),
             ):
            second = self.client.delete("/files/f1")

        self.assertEqual(second.status_code, 200)
        self.assertEqual(second.json(), {"file_id": "f1", "status": "deleted", "replicas_deleted": 2})
        self.assertEqual(len(recorded), 2)
        self.assertNotIn("f1", store.files)
        self.assertIn("f2", store.files)

    def test_concurrent_delete_returns_409_when_advisory_lock_held(self):
        @contextmanager
        def busy_lock(_lock_id, _job_name):
            yield False

        with mock.patch.object(self.mod, "advisory_lock_guard", side_effect=busy_lock):
            resp = self.client.delete("/files/f1")
        self.assertEqual(resp.status_code, 409)

    def test_repair_skips_deleting_files_and_refuses_to_record_replicas_for_them(self):
        store = self._make_sample_store()
        store.files["f1"].status = "deleting"

        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: store.make_session(self.mod)):
            snap = self.mod._load_repair_snapshot(100)
            self.assertEqual([c["id"] for c in snap["chunks"]], ["c3"])

            created = self.mod._record_repaired_replica("c1", "node-2", "f1_0")
            self.assertFalse(created)

            backfilled = self.mod._persist_backfilled_checksum("c1", "b" * 64)
            self.assertFalse(backfilled)


if __name__ == "__main__":
    unittest.main()
