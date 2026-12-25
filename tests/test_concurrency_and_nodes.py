import asyncio
import hashlib
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import declarative_base

REPO_ROOT = Path(__file__).resolve().parent.parent
COORDINATOR_DIR = REPO_ROOT / "coordinator"
COORDINATOR_MAIN_FILE = COORDINATOR_DIR / "app" / "main.py"


def load_coordinator_module():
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
            "coordinator_concurrency_isolated",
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
    def __init__(self, all_result=None, first_result=None):
        self._all_result = all_result if all_result is not None else []
        self._first_result = first_result

    def filter(self, *args, **kwargs):
        return self

    def order_by(self, *args, **kwargs):
        return self

    def limit(self, n):
        return _FakeQuery(all_result=self._all_result[:n], first_result=self._first_result)

    def all(self):
        return list(self._all_result)

    def first(self):
        return self._first_result


class _FakeUploadFile:
    def __init__(self, data: bytes, filename: str = "concurrent.bin"):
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


class _FakeResponse:
    def __init__(self, status_code=200, content=b"", json_data=None):
        self.status_code = status_code
        self.content = content
        self._json_data = json_data

    def json(self):
        return self._json_data

    def raise_for_status(self):
        pass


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
        return await self.get_handler(url, **kwargs)

    async def post(self, url, **kwargs):
        return await self.post_handler(url, **kwargs)

    async def delete(self, url, **kwargs):
        return await self.delete_handler(url, **kwargs)


def _node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


def _chunk(chunk_id, file_id="f1", chunk_number=0, size=10, checksum="a" * 64):
    return types.SimpleNamespace(
        id=chunk_id,
        file_id=file_id,
        chunk_number=chunk_number,
        size=size,
        checksum=checksum,
    )


class NodeManagementTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()
        self.client = TestClient(self.mod.app)
        self.addCleanup(self.client.close)
        self.addCleanup(self.mod.app.dependency_overrides.clear)

    def _override_db(self, db):
        def _dep():
            yield db

        self.mod.app.dependency_overrides[self.mod.get_db] = _dep

    def test_register_node_validates_and_rejects_duplicates(self):
        existing = [_node("node-1", "http://127.0.0.1:9001", "active")]
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=existing)
        self._override_db(db)

        # Invalid URLs and IDs
        for payload in (
            {"id": "../bad", "url": "http://127.0.0.1:9003"},
            {"id": "node-3", "url": "ftp://127.0.0.1:9003"},
            {"id": "node-3", "url": "http://user:pass@127.0.0.1:9003"},
            {"id": "node-3", "url": "http://127.0.0.1:9003/api"},
            {"id": "node-3", "url": "http://127.0.0.1:9003?x=1"},
            {"id": "node-3", "url": "http://127.0.0.1:9003", "status": "unknown"},
        ):
            with self.subTest(payload=payload):
                resp = self.client.post("/nodes", json=payload)
                self.assertEqual(resp.status_code, 400)

        # Duplicate ID
        self.assertEqual(
            self.client.post("/nodes", json={"id": "node-1", "url": "http://127.0.0.1:9009"}).status_code,
            409,
        )
        # Duplicate URL (normalized trailing slash)
        self.assertEqual(
            self.client.post("/nodes", json={"id": "node-9", "url": "http://127.0.0.1:9001/"}).status_code,
            409,
        )

        # Valid new node succeeds and normalizes URL
        ok = self.client.post("/nodes", json={"id": "node-3", "url": "http://127.0.0.1:9003/"})
        self.assertEqual(ok.status_code, 201)
        self.assertEqual(
            ok.json(),
            {"node_id": "node-3", "url": "http://127.0.0.1:9003", "status": "active"},
        )
        db.commit.assert_called_once()

    def test_deregister_node_blocks_in_use_and_allows_empty_node(self):
        # Node with stored replicas cannot be deregistered
        db_busy = mock.MagicMock()
        db_busy.query.side_effect = lambda model: (
            _FakeQuery(first_result=_node("node-1", "http://127.0.0.1:9001"))
            if model is self.mod.StorageNode
            else _FakeQuery(first_result=types.SimpleNamespace(id=1))
        )
        self._override_db(db_busy)
        busy_resp = self.client.delete("/nodes/node-1")
        self.assertEqual(busy_resp.status_code, 409)
        db_busy.delete.assert_not_called()

        # Empty node deregisters cleanly
        db_empty = mock.MagicMock()
        target = _node("node-3", "http://127.0.0.1:9003")
        db_empty.query.side_effect = lambda model: (
            _FakeQuery(first_result=target)
            if model is self.mod.StorageNode
            else _FakeQuery(first_result=None)
        )
        self._override_db(db_empty)
        ok_resp = self.client.delete("/nodes/node-3")
        self.assertEqual(ok_resp.status_code, 200)
        self.assertEqual(ok_resp.json(), {"node_id": "node-3", "status": "deregistered"})
        db_empty.delete.assert_called_once_with(target)
        db_empty.commit.assert_called_once()


class PlacementAndConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()
        self.mod._placement_cursor = 0
        self.mod._set_repair_cursor(None)

    def test_three_node_round_robin_placement_and_distinct_nodes(self):
        nodes = [
            _node("node-1", "http://n1:9001", "active"),
            _node("node-2", "http://n2:9002", "active"),
            _node("node-3", "http://n3:9003", "active"),
        ]
        sel1 = [n[0] for n in self.mod.select_placement_nodes(nodes, 2)]
        sel2 = [n[0] for n in self.mod.select_placement_nodes(nodes, 2)]
        sel3 = [n[0] for n in self.mod.select_placement_nodes(nodes, 2)]

        self.assertEqual(sel1, ["node-1", "node-2"])
        self.assertEqual(sel2, ["node-2", "node-3"])
        self.assertEqual(sel3, ["node-3", "node-1"])
        for selection in (sel1, sel2, sel3):
            self.assertEqual(len(set(selection)), 2)

        # RF=3 uses all three distinct nodes
        sel_rf3 = [n[0] for n in self.mod.select_placement_nodes(nodes, 3)]
        self.assertEqual(len(set(sel_rf3)), 3)

    def test_inactive_and_duplicate_nodes_excluded_from_placement(self):
        nodes = [
            _node("node-1", "http://n1:9001", "active"),
            _node("node-1", "http://n1:9001", "active"),  # duplicate entry
            _node("node-2", "http://n2:9002", "inactive"),
            _node("node-3", "http://n3:9003", "active"),
        ]
        selected = [n[0] for n in self.mod.select_placement_nodes(nodes, 2)]
        self.assertEqual(selected, ["node-1", "node-3"])

        # Only 1 unique active node left -> insufficient for RF=2
        insufficient = self.mod.select_placement_nodes(
            [_node("node-1", "http://n1:9001", "active"), _node("node-2", "http://n2:9002", "inactive")],
            2,
        )
        self.assertEqual(insufficient, [])

    def test_concurrent_uploads_track_separately_and_handle_metadata_conflict(self):
        nodes = [
            _node("node-1", "http://n1:9001", "active"),
            _node("node-2", "http://n2:9002", "active"),
            _node("node-3", "http://n3:9003", "active"),
        ]
        db1 = mock.MagicMock()
        db1.query.return_value = _FakeQuery(all_result=nodes)
        db2 = mock.MagicMock()
        db2.query.return_value = _FakeQuery(all_result=nodes)
        db2.commit.side_effect = IntegrityError("COMMIT", {}, Exception("duplicate key"))

        deleted_urls = []
        posted_by_url = []

        async def post_handler(url, data=None, **kwargs):
            posted_by_url.append((url, data["chunk_id"]))
            await asyncio.sleep(0)
            return _FakeResponse(200)

        async def delete_handler(url, **kwargs):
            deleted_urls.append(url)
            return _FakeResponse(200)

        async def run():
            with mock.patch.object(
                self.mod.httpx,
                "AsyncClient",
                side_effect=lambda **kw: _FakeAsyncClient(
                    post_handler=post_handler,
                    delete_handler=delete_handler,
                    **kw,
                ),
            ):
                t1 = asyncio.create_task(
                    self.mod.upload_file(file=_FakeUploadFile(b"file-one", "one.bin"), db=db1)
                )
                t2 = asyncio.create_task(
                    self.mod.upload_file(file=_FakeUploadFile(b"file-two", "two.bin"), db=db2)
                )
                res1 = await t1
                with self.assertRaises(HTTPException) as ctx:
                    await t2
                return res1, ctx.exception.status_code

        res1, status2 = asyncio.run(run())
        self.assertEqual(res1["total_chunks"], 1)
        self.assertEqual(status2, 409)
        self.assertEqual(len(deleted_urls), 2)  # failed upload cleaned up its 2 chunks
        self.assertEqual(self.mod._active_uploads, set())
        db2.rollback.assert_called_once()

    def test_concurrent_replica_insertion_handles_integrity_error(self):
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(first_result=None)
        db.commit.side_effect = IntegrityError("INSERT", {}, Exception("uq_chunk_replicas_chunk_id_node_id"))

        with mock.patch.object(self.mod, "SessionLocal", return_value=db):
            created = self.mod._record_repaired_replica("c1", "node-2", "f1_0")

        self.assertFalse(created)
        db.rollback.assert_called_once()
        db.close.assert_called_once()

    def test_repair_cursor_progresses_across_batches_and_wraps(self):
        all_chunks = [_chunk(f"c{i}") for i in range(1, 6)]  # c1..c5
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]

        def make_db(after_state):
            db = mock.MagicMock()

            def query_side_effect(model):
                if model is self.mod.StorageNode:
                    return _FakeQuery(all_result=nodes)
                if model is self.mod.FileMetadata:
                    return _FakeQuery(all_result=[], first_result=None)
                if model is self.mod.FileChunk:
                    q = _FakeQuery(all_result=all_chunks)

                    def filter_fn(*args, **kwargs):
                        # Use tracked cursor state since expressions are SQLAlchemy objects
                        cur = after_state["cursor"]
                        filtered = [c for c in all_chunks if cur is None or c.id > cur]
                        after_state["cursor"] = None  # next call without filter is wraparound
                        return _FakeQuery(all_result=filtered)

                    q.filter = filter_fn
                    return q
                if model is self.mod.ChunkReplica:
                    return _FakeQuery(all_result=[])
                raise AssertionError(f"Unexpected query: {model}")

            db.query.side_effect = query_side_effect
            return db

        # Batch 1: c1, c2 -> cursor=c2
        state = {"cursor": None}
        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: make_db(state)):
            snap1 = self.mod._load_repair_snapshot(2, after_chunk_id=None)
        self.assertEqual([c["id"] for c in snap1["chunks"]], ["c1", "c2"])
        self.assertEqual(snap1["next_cursor"], "c2")

        # Batch 2: c3, c4 -> cursor=c4
        state = {"cursor": "c2"}
        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: make_db(state)):
            snap2 = self.mod._load_repair_snapshot(2, after_chunk_id="c2")
        self.assertEqual([c["id"] for c in snap2["chunks"]], ["c3", "c4"])
        self.assertEqual(snap2["next_cursor"], "c4")

        # Batch 3: c5 -> wraps to None
        state = {"cursor": "c4"}
        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: make_db(state)):
            snap3 = self.mod._load_repair_snapshot(2, after_chunk_id="c4")
        self.assertEqual([c["id"] for c in snap3["chunks"]], ["c5"])
        self.assertIsNone(snap3["next_cursor"])

        # Past-end cursor wraps immediately back to c1, c2
        state = {"cursor": "c5"}
        with mock.patch.object(self.mod, "SessionLocal", side_effect=lambda: make_db(state)):
            snap4 = self.mod._load_repair_snapshot(2, after_chunk_id="c5")
        self.assertEqual([c["id"] for c in snap4["chunks"]], ["c1", "c2"])
        self.assertEqual(snap4["next_cursor"], "c2")

    def test_advisory_lock_acquire_contention_and_release_on_cancel(self):
        executed_sql = []

        def make_pg_db(lock_acquired: bool):
            conn = mock.MagicMock()

            def exec_side_effect(stmt, params=None):
                sql = str(stmt)
                executed_sql.append((sql, params))
                result = mock.MagicMock()
                result.scalar.return_value = lock_acquired
                return result

            conn.execute.side_effect = exec_side_effect
            bind = mock.MagicMock()
            bind.dialect.name = "postgresql"
            bind.connect.return_value = conn
            db = mock.MagicMock()
            db.get_bind.return_value = bind
            return db, conn

        # Case 1: Acquired and explicitly unlocked on normal exit
        db_ok, conn_ok = make_pg_db(True)
        with mock.patch.object(self.mod, "SessionLocal", return_value=db_ok):
            with self.mod.advisory_lock_guard(self.mod.REPAIR_ADVISORY_LOCK_ID, "replica_repair") as acquired:
                self.assertTrue(acquired)
        self.assertIn("pg_try_advisory_lock", executed_sql[0][0])
        self.assertIn("pg_advisory_unlock", executed_sql[1][0])
        conn_ok.close.assert_called_once()
        db_ok.close.assert_called_once()

        # Case 2: Held by another coordinator -> yields False and does NOT unlock
        executed_sql.clear()
        db_busy, conn_busy = make_pg_db(False)
        with mock.patch.object(self.mod, "SessionLocal", return_value=db_busy):
            with self.mod.advisory_lock_guard(self.mod.ORPHAN_GC_ADVISORY_LOCK_ID, "orphan_gc") as acquired:
                self.assertFalse(acquired)
        self.assertEqual(len(executed_sql), 1)
        self.assertIn("pg_try_advisory_lock", executed_sql[0][0])
        conn_busy.close.assert_called_once()
        db_busy.close.assert_called_once()

        # Case 3: CancelledError still releases lock and closes connection
        executed_sql.clear()
        db_cancel, conn_cancel = make_pg_db(True)
        with mock.patch.object(self.mod, "SessionLocal", return_value=db_cancel):
            with self.assertRaises(asyncio.CancelledError):
                with self.mod.advisory_lock_guard(self.mod.REPAIR_ADVISORY_LOCK_ID, "replica_repair") as acquired:
                    self.assertTrue(acquired)
                    raise asyncio.CancelledError()
        self.assertIn("pg_try_advisory_lock", executed_sql[0][0])
        self.assertIn("pg_advisory_unlock", executed_sql[1][0])
        conn_cancel.close.assert_called_once()
        db_cancel.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
