import asyncio
import hashlib
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

import httpx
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
            "coordinator_repair_isolated",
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

    def limit(self, *args, **kwargs):
        return self

    def all(self):
        return self._all_result

    def first(self):
        return self._first_result


class _FakeResponse:
    def __init__(self, status_code=200, content=b"", json_data=None, raise_json=False):
        self.status_code = status_code
        self.content = content
        self._json_data = json_data
        self._raise_json = raise_json

    def json(self):
        if self._raise_json:
            raise ValueError("bad json")
        return self._json_data


class _FakeAsyncClient:
    def __init__(self, get_handler=None, post_handler=None, **kwargs):
        self.get_handler = get_handler
        self.post_handler = post_handler

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def get(self, url, **kwargs):
        return await self.get_handler(url, **kwargs)

    async def post(self, url, **kwargs):
        return await self.post_handler(url, **kwargs)


def _node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


def _chunk(chunk_id, file_id, chunk_number, size, checksum):
    return types.SimpleNamespace(
        id=chunk_id,
        file_id=file_id,
        chunk_number=chunk_number,
        size=size,
        checksum=checksum,
    )


def _replica(chunk_id, node_id, chunk_key):
    return types.SimpleNamespace(
        chunk_id=chunk_id,
        node_id=node_id,
        chunk_key=chunk_key,
    )


class EfficientReplicaRepairTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()

    def _make_snapshot_db(self, nodes, chunks, replicas, events=None):
        db = mock.MagicMock()
        if events is not None:
            db.close.side_effect = lambda: events.append("snapshot_db.close")

        def query_side_effect(model):
            if model is self.mod.StorageNode:
                return _FakeQuery(all_result=nodes)
            if model is self.mod.FileMetadata:
                return _FakeQuery(all_result=[], first_result=None)
            if model is self.mod.FileChunk:
                return _FakeQuery(all_result=chunks)
            if model is self.mod.ChunkReplica:
                return _FakeQuery(all_result=replicas)
            raise AssertionError(f"Unexpected query: {model}")

        db.query.side_effect = query_side_effect
        return db

    def test_no_missing_replicas_skips_chunk_download(self):
        payload = b"healthy-chunk-data"
        sha = hashlib.sha256(payload).hexdigest()
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]
        chunks = [_chunk("c1", "f1", 0, len(payload), sha)]
        replicas = [_replica("c1", "node-1", "f1_0"), _replica("c1", "node-2", "f1_0")]
        db = self._make_snapshot_db(nodes, chunks, replicas)
        list_calls = []

        async def get_handler(url, **kwargs):
            if url.endswith("/chunks"):
                list_calls.append(url)
                return _FakeResponse(
                    status_code=200,
                    json_data={"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]},
                )
            raise AssertionError(f"Must not download healthy chunk bytes: {url}")

        async def post_handler(url, **kwargs):
            raise AssertionError(f"Must not upload when healthy: {url}")

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, post_handler=post_handler, **kw),
             ):
            summary = asyncio.run(self.mod.run_repair_cycle_once(replication_factor=2))

        self.assertEqual(len(list_calls), 2)
        self.assertEqual(
            summary,
            {
                "chunks_checked": 1,
                "chunks_repaired": 0,
                "replicas_created": 0,
                "failures": 0,
                "skipped": 0,
            },
        )
        db.close.assert_called_once()

    def test_one_missing_replica_repairs_and_verifies_destination(self):
        payload = b"replicated-data-bytes"
        sha = hashlib.sha256(payload).hexdigest()
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]
        chunks = [_chunk("c1", "f1", 0, len(payload), sha)]
        replicas = [_replica("c1", "node-1", "f1_0")]
        db = self._make_snapshot_db(nodes, chunks, replicas)
        posted = []

        async def get_handler(url, **kwargs):
            if url == "http://n1:9001/chunks":
                return _FakeResponse(200, json_data={"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]})
            if url == "http://n2:9002/chunks":
                return _FakeResponse(200, json_data={"chunks": []})
            if url == "http://n1:9001/chunks/f1_0":
                return _FakeResponse(200, content=payload)
            raise AssertionError(f"Unexpected GET {url}")

        async def post_handler(url, data=None, files=None, **kwargs):
            posted.append((url, data))
            return _FakeResponse(
                200,
                json_data={"chunk_id": "f1_0", "size": len(payload), "sha256": sha},
            )

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod, "_record_repaired_replica", return_value=True) as record_fn, \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, post_handler=post_handler, **kw),
             ):
            summary = asyncio.run(self.mod.run_repair_cycle_once(replication_factor=2))

        self.assertEqual(len(posted), 1)
        self.assertEqual(posted[0][0], "http://n2:9002/chunks")
        self.assertEqual(posted[0][1], {"chunk_id": "f1_0", "expected_checksum": sha})
        record_fn.assert_called_once_with("c1", "node-2", "f1_0")
        self.assertEqual(
            summary,
            {
                "chunks_checked": 1,
                "chunks_repaired": 1,
                "replicas_created": 1,
                "failures": 0,
                "skipped": 0,
            },
        )

    def test_corrupt_source_falls_back_to_healthy_source(self):
        payload = b"good-source-payload"
        corrupt = b"X" * len(payload)
        sha = hashlib.sha256(payload).hexdigest()
        nodes = [
            _node("node-1", "http://n1:9001"),
            _node("node-2", "http://n2:9002"),
            _node("node-3", "http://n3:9003"),
        ]
        chunks = [_chunk("c1", "f1", 0, len(payload), sha)]
        replicas = [
            _replica("c1", "node-1", "f1_0"),
            _replica("c1", "node-2", "f1_0"),
        ]
        db = self._make_snapshot_db(nodes, chunks, replicas)
        uploaded_bodies = []

        async def get_handler(url, **kwargs):
            if url == "http://n1:9001/chunks" or url == "http://n2:9002/chunks":
                return _FakeResponse(200, json_data={"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]})
            if url == "http://n3:9003/chunks":
                return _FakeResponse(200, json_data={"chunks": []})
            if url == "http://n1:9001/chunks/f1_0":
                return _FakeResponse(200, content=corrupt)
            if url == "http://n2:9002/chunks/f1_0":
                return _FakeResponse(200, content=payload)
            raise AssertionError(f"Unexpected GET {url}")

        async def post_handler(url, data=None, files=None, **kwargs):
            _, body, _ = files["file"]
            uploaded_bodies.append((url, body))
            return _FakeResponse(
                200,
                json_data={"chunk_id": "f1_0", "size": len(payload), "sha256": sha},
            )

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod, "_record_repaired_replica", return_value=True) as record_fn, \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, post_handler=post_handler, **kw),
             ):
            # RF=3 forces repair while node-1 is corrupt and node-2 is valid
            summary = asyncio.run(self.mod.run_repair_cycle_once(replication_factor=3))

        # Both node-1 (corrupt) and node-3 (missing) get repaired from node-2's verified bytes
        self.assertTrue(all(body == payload for _, body in uploaded_bodies))
        self.assertEqual(sorted(u for u, _ in uploaded_bodies), ["http://n1:9001/chunks", "http://n3:9003/chunks"])
        self.assertEqual(record_fn.call_count, 2)
        self.assertEqual(summary["chunks_repaired"], 1)
        self.assertEqual(summary["replicas_created"], 2)
        self.assertEqual(summary["failures"], 0)

    def test_destination_checksum_mismatch_never_records_replica(self):
        payload = b"verified-source"
        sha = hashlib.sha256(payload).hexdigest()
        wrong_sha = "0" * 64
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]
        chunks = [_chunk("c1", "f1", 0, len(payload), sha)]
        replicas = [_replica("c1", "node-1", "f1_0")]
        db = self._make_snapshot_db(nodes, chunks, replicas)

        async def get_handler(url, **kwargs):
            if url == "http://n1:9001/chunks":
                return _FakeResponse(200, json_data={"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]})
            if url == "http://n2:9002/chunks":
                return _FakeResponse(200, json_data={"chunks": []})
            if url == "http://n1:9001/chunks/f1_0":
                return _FakeResponse(200, content=payload)
            raise AssertionError(f"Unexpected GET {url}")

        async def post_handler(url, **kwargs):
            return _FakeResponse(
                200,
                json_data={"chunk_id": "f1_0", "size": len(payload), "sha256": wrong_sha},
            )

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod, "_record_repaired_replica") as record_fn, \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, post_handler=post_handler, **kw),
             ):
            summary = asyncio.run(self.mod.run_repair_cycle_once(replication_factor=2))

        record_fn.assert_not_called()
        self.assertEqual(summary["chunks_repaired"], 0)
        self.assertEqual(summary["replicas_created"], 0)
        self.assertEqual(summary["failures"], 1)

    def test_all_sources_unavailable_logs_failure_without_deleting_metadata(self):
        payload = b"missing-everywhere"
        sha = hashlib.sha256(payload).hexdigest()
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]
        chunks = [_chunk("c1", "f1", 0, len(payload), sha)]
        replicas = [_replica("c1", "node-1", "f1_0")]
        db = self._make_snapshot_db(nodes, chunks, replicas)

        async def get_handler(url, **kwargs):
            if url == "http://n1:9001/chunks":
                return _FakeResponse(200, json_data={"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]})
            if url == "http://n2:9002/chunks":
                return _FakeResponse(200, json_data={"chunks": []})
            if url == "http://n1:9001/chunks/f1_0":
                return _FakeResponse(503)
            raise AssertionError(f"Unexpected GET {url}")

        async def post_handler(url, **kwargs):
            raise AssertionError("Must not POST when no valid source exists")

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod, "_record_repaired_replica") as record_fn, \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, post_handler=post_handler, **kw),
             ):
            summary = asyncio.run(self.mod.run_repair_cycle_once(replication_factor=2))

        record_fn.assert_not_called()
        db.delete.assert_not_called()
        self.assertEqual(summary["failures"], 1)
        self.assertEqual(summary["chunks_repaired"], 0)

    def test_partial_repair_failure_preserves_valid_replicas_and_avoids_retry_loop(self):
        payload = b"partial-repair-bytes"
        sha = hashlib.sha256(payload).hexdigest()
        nodes = [
            _node("node-1", "http://n1:9001"),
            _node("node-2", "http://n2:9002"),
            _node("node-3", "http://n3:9003"),
        ]
        chunks = [
            _chunk("c1", "f1", 0, len(payload), sha),
            _chunk("c2", "f1", 1, len(payload), sha),
        ]
        replicas = [
            _replica("c1", "node-1", "f1_0"),
            _replica("c2", "node-1", "f1_1"),
        ]
        db = self._make_snapshot_db(nodes, chunks, replicas)
        post_attempts = []

        async def get_handler(url, **kwargs):
            if url == "http://n1:9001/chunks":
                return _FakeResponse(
                    200,
                    json_data={
                        "chunks": [
                            {"chunk_id": "f1_0", "size": len(payload)},
                            {"chunk_id": "f1_1", "size": len(payload)},
                        ]
                    },
                )
            if url.endswith("/chunks"):
                return _FakeResponse(200, json_data={"chunks": []})
            return _FakeResponse(200, content=payload)

        async def post_handler(url, data=None, **kwargs):
            post_attempts.append((url, data["chunk_id"]))
            if "n2:9002" in url:
                raise httpx.ConnectError("node-2 dropped")
            return _FakeResponse(
                200,
                json_data={"chunk_id": data["chunk_id"], "size": len(payload), "sha256": sha},
            )

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod, "_record_repaired_replica", return_value=True) as record_fn, \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, post_handler=post_handler, **kw),
             ):
            summary = asyncio.run(self.mod.run_repair_cycle_once(replication_factor=2))

        # node-2 failed once on c1 and was skipped on c2 (no tight retry across chunks)
        n2_posts = [p for p in post_attempts if "n2:9002" in p[0]]
        self.assertEqual(len(n2_posts), 1)
        self.assertEqual(record_fn.call_count, 2)
        db.delete.assert_not_called()
        self.assertEqual(summary["chunks_checked"], 2)
        self.assertEqual(summary["chunks_repaired"], 2)
        self.assertEqual(summary["replicas_created"], 2)
        self.assertEqual(summary["failures"], 1)

    def test_record_repaired_replica_prevents_duplicates(self):
        # Existing row updates without inserting a duplicate
        existing_row = types.SimpleNamespace(chunk_id="c1", node_id="node-2", chunk_key="old_key")
        db_existing = mock.MagicMock()
        db_existing.query.return_value = _FakeQuery(first_result=existing_row)

        with mock.patch.object(self.mod, "SessionLocal", return_value=db_existing):
            created = self.mod._record_repaired_replica("c1", "node-2", "f1_0")

        self.assertFalse(created)
        self.assertEqual(existing_row.chunk_key, "f1_0")
        db_existing.add.assert_not_called()
        db_existing.commit.assert_called_once()
        db_existing.close.assert_called_once()

        # Concurrent unique constraint conflict rolls back cleanly without crashing
        db_race = mock.MagicMock()
        db_race.query.return_value = _FakeQuery(first_result=None)
        db_race.commit.side_effect = IntegrityError("INSERT", {}, Exception("duplicate key"))

        with mock.patch.object(self.mod, "SessionLocal", return_value=db_race):
            created_race = self.mod._record_repaired_replica("c1", "node-2", "f1_0")

        self.assertFalse(created_race)
        db_race.rollback.assert_called_once()
        db_race.close.assert_called_once()

    def test_database_session_closed_before_network_operations(self):
        payload = b"order-check"
        sha = hashlib.sha256(payload).hexdigest()
        nodes = [_node("node-1", "http://n1:9001"), _node("node-2", "http://n2:9002")]
        chunks = [_chunk("c1", "f1", 0, len(payload), sha)]
        replicas = [_replica("c1", "node-1", "f1_0")]
        events = []
        db = self._make_snapshot_db(nodes, chunks, replicas, events=events)

        async def get_handler(url, **kwargs):
            events.append(f"GET:{url}")
            if url == "http://n1:9001/chunks":
                return _FakeResponse(200, json_data={"chunks": [{"chunk_id": "f1_0", "size": len(payload)}]})
            if url == "http://n2:9002/chunks":
                return _FakeResponse(200, json_data={"chunks": []})
            return _FakeResponse(200, content=payload)

        async def post_handler(url, **kwargs):
            events.append(f"POST:{url}")
            return _FakeResponse(
                200,
                json_data={"chunk_id": "f1_0", "size": len(payload), "sha256": sha},
            )

        def record_fn(chunk_id, node_id, chunk_key):
            events.append("record_replica")
            return True

        with mock.patch.object(self.mod, "SessionLocal", return_value=db), \
             mock.patch.object(self.mod, "_record_repaired_replica", side_effect=record_fn), \
             mock.patch.object(
                 self.mod.httpx,
                 "AsyncClient",
                 side_effect=lambda **kw: _FakeAsyncClient(get_handler=get_handler, post_handler=post_handler, **kw),
             ):
            asyncio.run(self.mod.run_repair_cycle_once(replication_factor=2))

        self.assertEqual(events[0], "snapshot_db.close")
        self.assertTrue(events[1].startswith("GET:"))
        self.assertIn("POST:http://n2:9002/chunks", events)
        self.assertLess(events.index("POST:http://n2:9002/chunks"), events.index("record_replica"))


if __name__ == "__main__":
    unittest.main()
