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
from fastapi.responses import StreamingResponse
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
            "coordinator_streaming_isolated",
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


class _FakeUploadFile:
    def __init__(self, data: bytes, filename: str = "stream.bin", max_step: int = 400_000):
        self.filename = filename
        self._data = data
        self._pos = 0
        self._max_step = max_step
        self.read_sizes = []

    async def read(self, size: int = -1) -> bytes:
        self.read_sizes.append(size)
        if size is None or size < 0:
            raise AssertionError("Whole-file read(-1) is forbidden in streaming upload")
        take = min(size, self._max_step, len(self._data) - self._pos)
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

    def order_by(self, *args, **kwargs):
        return self

    def all(self):
        return self._all_result

    def first(self):
        return self._first_result


class _FakeResponse:
    def __init__(self, status_code=200, content=b"", text="", stream_parts=None, on_part=None):
        self.status_code = status_code
        self.content = content
        self.text = text
        self._stream_parts = stream_parts
        self._on_part = on_part

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"HTTP {self.status_code}",
                request=httpx.Request("DELETE", "http://test"),
                response=httpx.Response(self.status_code),
            )

    async def aiter_bytes(self):
        if self._stream_parts is not None:
            for part in self._stream_parts:
                if self._on_part is not None:
                    self._on_part(part)
                yield part
        elif self.content:
            step = 64 * 1024
            for start in range(0, len(self.content), step):
                part = self.content[start:start + step]
                if self._on_part is not None:
                    self._on_part(part)
                yield part


class _StreamContext:
    def __init__(self, response):
        self._response = response

    async def __aenter__(self):
        return self._response

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeAsyncClient:
    def __init__(self, post_handler=None, delete_handler=None, stream_handler=None, **kwargs):
        self.post_handler = post_handler
        self.delete_handler = delete_handler
        self.stream_handler = stream_handler
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.closed = True
        return False

    async def aclose(self):
        self.closed = True

    async def post(self, url, **kwargs):
        return await self.post_handler(url, **kwargs)

    async def delete(self, url, **kwargs):
        return await self.delete_handler(url, **kwargs)

    def stream(self, method, url, **kwargs):
        if method != "GET":
            raise AssertionError(f"Unexpected stream method: {method}")
        return _StreamContext(self.stream_handler(url, **kwargs))


def _make_node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


class StreamingUploadDownloadTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_coordinator_module()

    def test_upload_streams_multi_chunk_file_with_short_db_transactions(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        events = []
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=nodes)
        db.close.side_effect = lambda: events.append("db.close")
        db.add.side_effect = lambda obj: events.append(f"db.add:{type(obj).__name__}")
        db.commit.side_effect = lambda: events.append("db.commit")

        # 2.5 MiB -> 3 chunks (1 MiB, 1 MiB, 0.5 MiB)
        payload = (b"A" * 1024 * 1024) + (b"B" * 1024 * 1024) + (b"C" * 512 * 1024)
        upload = _FakeUploadFile(payload, filename="big.bin", max_step=400_000)
        uploaded_chunks = []

        async def post_handler(url, data=None, files=None, **kwargs):
            _, body, _ = files["file"]
            events.append(f"post:{data['chunk_id']}")
            uploaded_chunks.append((url, data["chunk_id"], data["expected_checksum"], body))
            self.assertLessEqual(len(body), self.mod.CHUNK_SIZE)
            self.assertEqual(data["expected_checksum"], hashlib.sha256(body).hexdigest())
            return _FakeResponse(status_code=200)

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(post_handler=post_handler, **kw),
        ):
            result = asyncio.run(self.mod.upload_file(file=upload, db=db))

        # No whole-file read allowed
        self.assertTrue(all(0 < s <= self.mod.CHUNK_SIZE for s in upload.read_sizes))
        self.assertEqual(result["size"], len(payload))
        self.assertEqual(result["total_chunks"], 3)
        self.assertEqual(result["replication_factor"], 2)
        self.assertEqual(
            [c["chunk_size"] for c in result["chunks"]],
            [1024 * 1024, 1024 * 1024, 512 * 1024],
        )
        self.assertEqual(len(uploaded_chunks), 6)  # 3 chunks * 2 replicas

        # Short transactions: db.close before first POST, db.add/db.commit after last POST
        close_idx = events.index("db.close")
        first_post_idx = next(i for i, e in enumerate(events) if e.startswith("post:"))
        last_post_idx = max(i for i, e in enumerate(events) if e.startswith("post:"))
        first_add_idx = next(i for i, e in enumerate(events) if e.startswith("db.add:"))
        commit_idx = events.index("db.commit")
        self.assertLess(close_idx, first_post_idx)
        self.assertLess(last_post_idx, first_add_idx)
        self.assertLess(first_add_idx, commit_idx)

    def test_upload_empty_file_succeeds_with_zero_chunks(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=nodes)
        upload = _FakeUploadFile(b"", filename="empty.bin")

        async def post_handler(url, **kwargs):
            raise AssertionError("No chunk POST expected for empty file")

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(post_handler=post_handler, **kw),
        ):
            result = asyncio.run(self.mod.upload_file(file=upload, db=db))

        self.assertEqual(result["size"], 0)
        self.assertEqual(result["total_chunks"], 0)
        self.assertEqual(result["chunks"], [])
        self.assertEqual(result["replication_factor"], 2)
        db.commit.assert_called_once()
        db.rollback.assert_not_called()

    def test_upload_partial_failure_cleans_up_previous_chunks_without_metadata(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=nodes)
        payload = (b"X" * 1024 * 1024) + (b"Y" * 128 * 1024)
        upload = _FakeUploadFile(payload, filename="partial.bin")
        deleted = []

        async def post_handler(url, data=None, **kwargs):
            # Fail on chunk 1, node-2
            if data["chunk_id"].endswith("_1") and "node-2" in url:
                return _FakeResponse(status_code=500, text="disk full")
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
            with self.assertRaises(HTTPException) as ctx:
                asyncio.run(self.mod.upload_file(file=upload, db=db))

        self.assertEqual(ctx.exception.status_code, 502)
        self.assertEqual(len(deleted), 3)  # chunk 0 (n1, n2) + chunk 1 (n1)
        db.add.assert_not_called()
        db.commit.assert_not_called()
        db.rollback.assert_called_once()

    def test_upload_cancellation_rolls_back_and_cleans_up_partial_chunks(self):
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
        ]
        db = mock.MagicMock()
        db.query.return_value = _FakeQuery(all_result=nodes)
        payload = (b"1" * 1024 * 1024) + (b"2" * 64 * 1024)
        upload = _FakeUploadFile(payload, filename="cancel.bin")
        deleted = []

        async def post_handler(url, data=None, **kwargs):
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

        self.assertEqual(len(deleted), 2)  # chunk 0 on node-1 and node-2
        db.add.assert_not_called()
        db.commit.assert_not_called()
        db.rollback.assert_called_once()

    def _build_download_db(self, metadata, chunks, nodes, replicas_by_chunk):
        db = mock.MagicMock()

        def query_side_effect(model):
            if model is self.mod.FileMetadata:
                return _FakeQuery(first_result=metadata)
            if model is self.mod.FileChunk:
                return _FakeQuery(all_result=chunks)
            if model is self.mod.StorageNode:
                return _FakeQuery(all_result=nodes)
            if model is self.mod.ChunkReplica:
                chunk_idx = len(db._replica_calls)
                db._replica_calls.append(chunk_idx)
                return _FakeQuery(all_result=replicas_by_chunk[chunk_idx])
            raise AssertionError(f"Unexpected model query: {model}")

        db._replica_calls = []
        db.query.side_effect = query_side_effect
        return db

    def test_download_streams_multi_chunk_and_closes_db_before_streaming(self):
        c0 = b"a" * 1024
        c1 = b"b" * 1024
        c2 = b"c" * 512
        full = c0 + c1 + c2
        metadata = types.SimpleNamespace(id="f1", filename="report.pdf", size=len(full))
        chunks = [
            types.SimpleNamespace(id="ch0", chunk_number=0, size=len(c0), checksum=hashlib.sha256(c0).hexdigest()),
            types.SimpleNamespace(id="ch1", chunk_number=1, size=len(c1), checksum=hashlib.sha256(c1).hexdigest()),
            types.SimpleNamespace(id="ch2", chunk_number=2, size=len(c2), checksum=hashlib.sha256(c2).hexdigest()),
        ]
        nodes = [_make_node("node-1", "http://node-1:9001"), _make_node("node-2", "http://node-2:9002")]
        replicas_by_chunk = [
            [types.SimpleNamespace(node_id="node-1", chunk_key="f1_0")],
            [types.SimpleNamespace(node_id="node-2", chunk_key="f1_1")],
            [types.SimpleNamespace(node_id="node-1", chunk_key="f1_2")],
        ]
        db = self._build_download_db(metadata, chunks, nodes, replicas_by_chunk)
        events = []
        db.close.side_effect = lambda: events.append("db.close")
        payload_map = {"f1_0": c0, "f1_1": c1, "f1_2": c2}
        clients = []

        def stream_handler(url, **kwargs):
            key = url.rsplit("/", 1)[-1]
            events.append(f"get:{key}")
            return _FakeResponse(status_code=200, content=payload_map[key])

        def make_client(**kw):
            c = _FakeAsyncClient(stream_handler=stream_handler, **kw)
            clients.append(c)
            return c

        async def run():
            resp = await self.mod.download_file("f1", db=db)
            self.assertIsInstance(resp, StreamingResponse)
            self.assertEqual(resp.headers["content-length"], str(len(full)))
            parts = []
            async for chunk in resp.body_iterator:
                parts.append(chunk)
            return parts

        with mock.patch.object(self.mod.httpx, "AsyncClient", side_effect=make_client):
            parts = asyncio.run(run())

        self.assertEqual(parts, [c0, c1, c2])
        self.assertEqual(b"".join(parts), full)
        self.assertEqual(events[0], "db.close")
        self.assertTrue(all(c.closed for c in clients))

    def test_download_empty_file_and_size_mismatch(self):
        nodes = [_make_node("node-1", "http://node-1:9001")]
        db_ok = self._build_download_db(
            types.SimpleNamespace(id="e1", filename="empty.txt", size=0),
            [],
            nodes,
            [],
        )

        async def run_empty():
            resp = await self.mod.download_file("e1", db=db_ok)
            self.assertEqual(resp.headers["content-length"], "0")
            body = b""
            async for chunk in resp.body_iterator:
                body += chunk
            return body

        self.assertEqual(asyncio.run(run_empty()), b"")
        db_ok.close.assert_called_once()

        db_bad = self._build_download_db(
            types.SimpleNamespace(id="e2", filename="bad.txt", size=42),
            [],
            nodes,
            [],
        )
        with self.assertRaises(HTTPException) as ctx:
            asyncio.run(self.mod.download_file("e2", db=db_bad))
        self.assertEqual(ctx.exception.status_code, 500)

    def test_download_fails_over_on_unavailable_corrupt_and_oversized_replicas(self):
        c0 = b"chunk-zero-ok"
        c1 = b"chunk-one-ok"
        corrupt_same_len = b"X" * len(c1)
        metadata = types.SimpleNamespace(id="f2", filename="failover.bin", size=len(c0) + len(c1))
        chunks = [
            types.SimpleNamespace(id="ch0", chunk_number=0, size=len(c0), checksum=hashlib.sha256(c0).hexdigest()),
            types.SimpleNamespace(id="ch1", chunk_number=1, size=len(c1), checksum=hashlib.sha256(c1).hexdigest()),
        ]
        nodes = [
            _make_node("node-1", "http://node-1:9001"),
            _make_node("node-2", "http://node-2:9002"),
            _make_node("node-3", "http://node-3:9003"),
        ]
        replicas_by_chunk = [
            [
                types.SimpleNamespace(node_id="node-1", chunk_key="f2_0"),
                types.SimpleNamespace(node_id="node-2", chunk_key="f2_0"),
            ],
            [
                types.SimpleNamespace(node_id="node-1", chunk_key="f2_1"),
                types.SimpleNamespace(node_id="node-2", chunk_key="f2_1"),
                types.SimpleNamespace(node_id="node-3", chunk_key="f2_1"),
            ],
        ]
        db = self._build_download_db(metadata, chunks, nodes, replicas_by_chunk)
        oversized_parts_read = {"count": 0}

        def stream_handler(url, **kwargs):
            if url == "http://node-1:9001/chunks/f2_0":
                return _FakeResponse(status_code=500)
            if url == "http://node-2:9002/chunks/f2_0":
                return _FakeResponse(status_code=200, content=c0)
            if url == "http://node-1:9001/chunks/f2_1":
                return _FakeResponse(status_code=200, content=corrupt_same_len)
            if url == "http://node-2:9002/chunks/f2_1":
                return _FakeResponse(
                    status_code=200,
                    stream_parts=[b"Z" * 100 for _ in range(10)],
                    on_part=lambda _: oversized_parts_read.__setitem__(
                        "count", oversized_parts_read["count"] + 1
                    ),
                )
            if url == "http://node-3:9003/chunks/f2_1":
                return _FakeResponse(status_code=200, content=c1)
            raise AssertionError(f"Unexpected URL: {url}")

        async def run():
            resp = await self.mod.download_file("f2", db=db)
            body = b""
            async for part in resp.body_iterator:
                body += part
            return body

        with mock.patch.object(
            self.mod.httpx,
            "AsyncClient",
            side_effect=lambda **kw: _FakeAsyncClient(stream_handler=stream_handler, **kw),
        ):
            body = asyncio.run(run())

        self.assertEqual(body, c0 + c1)
        # Stopped reading oversized replica immediately on the first part (100 > len(c1))
        self.assertEqual(oversized_parts_read["count"], 1)

    def test_download_first_chunk_unavailable_returns_503_and_closes_client(self):
        c0 = b"expected"
        metadata = types.SimpleNamespace(id="f3", filename="missing.bin", size=len(c0))
        chunks = [
            types.SimpleNamespace(id="ch0", chunk_number=0, size=len(c0), checksum=hashlib.sha256(c0).hexdigest()),
        ]
        nodes = [_make_node("node-1", "http://node-1:9001"), _make_node("node-2", "http://node-2:9002")]
        replicas_by_chunk = [[
            types.SimpleNamespace(node_id="node-1", chunk_key="f3_0"),
            types.SimpleNamespace(node_id="node-2", chunk_key="f3_0"),
        ]]
        db = self._build_download_db(metadata, chunks, nodes, replicas_by_chunk)
        clients = []

        def stream_handler(url, **kwargs):
            if "node-1" in url:
                return _FakeResponse(status_code=404)
            return _FakeResponse(status_code=200, content=b"BAD_HASH")

        def make_client(**kw):
            c = _FakeAsyncClient(stream_handler=stream_handler, **kw)
            clients.append(c)
            return c

        with mock.patch.object(self.mod.httpx, "AsyncClient", side_effect=make_client):
            with self.assertRaises(HTTPException) as ctx:
                asyncio.run(self.mod.download_file("f3", db=db))

        self.assertEqual(ctx.exception.status_code, 503)
        self.assertTrue(all(c.closed for c in clients))

    def test_download_mid_stream_failure_aborts_and_closes_client(self):
        c0 = b"first-chunk"
        c1 = b"second-chunk"
        metadata = types.SimpleNamespace(id="f4", filename="midfail.bin", size=len(c0) + len(c1))
        chunks = [
            types.SimpleNamespace(id="ch0", chunk_number=0, size=len(c0), checksum=hashlib.sha256(c0).hexdigest()),
            types.SimpleNamespace(id="ch1", chunk_number=1, size=len(c1), checksum=hashlib.sha256(c1).hexdigest()),
        ]
        nodes = [_make_node("node-1", "http://node-1:9001")]
        replicas_by_chunk = [
            [types.SimpleNamespace(node_id="node-1", chunk_key="f4_0")],
            [types.SimpleNamespace(node_id="node-1", chunk_key="f4_1")],
        ]
        db = self._build_download_db(metadata, chunks, nodes, replicas_by_chunk)
        clients = []

        def stream_handler(url, **kwargs):
            if url.endswith("f4_0"):
                return _FakeResponse(status_code=200, content=c0)
            return _FakeResponse(status_code=503)

        def make_client(**kw):
            c = _FakeAsyncClient(stream_handler=stream_handler, **kw)
            clients.append(c)
            return c

        async def run():
            resp = await self.mod.download_file("f4", db=db)
            yielded = []
            with self.assertRaises(HTTPException) as ctx:
                async for part in resp.body_iterator:
                    yielded.append(part)
            return yielded, ctx.exception.status_code

        with mock.patch.object(self.mod.httpx, "AsyncClient", side_effect=make_client):
            yielded, status = asyncio.run(run())

        self.assertEqual(yielded, [c0])
        self.assertEqual(status, 503)
        self.assertTrue(all(c.closed for c in clients))


if __name__ == "__main__":
    unittest.main()
