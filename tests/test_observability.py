import asyncio
import hashlib
import importlib.util
import json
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

TEST_TOKEN = "super-secret-internal-token-xyz-123"
TEST_DSN = "postgresql://alice:s3cr3tPass@db.internal:5432/dfs"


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
                "coordinator_obs_isolated",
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
            f"storage_node_obs_{label.replace('-', '_')}",
            STORAGE_NODE_MAIN_FILE,
        )
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Could not load module from {STORAGE_NODE_MAIN_FILE}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.app.dependency_overrides[module.get_chunk_dir] = lambda: chunk_dir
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


class _FakeResponse:
    def __init__(self, status_code=200, content=b"", json_data=None, text=""):
        self.status_code = status_code
        self.content = content
        self._json_data = json_data
        self.text = text

    def json(self):
        return self._json_data

    def raise_for_status(self):
        pass

    async def aiter_bytes(self):
        if self.content:
            yield self.content


class _FakeAsyncClient:
    def __init__(self, recorded_headers=None, handler=None, headers=None, **kwargs):
        self.headers = dict(headers or {})
        self.recorded_headers = recorded_headers
        self.handler = handler

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def aclose(self):
        pass

    async def get(self, url, **kwargs):
        if self.recorded_headers is not None:
            self.recorded_headers.append(("GET", url, dict(self.headers)))
        return self.handler("GET", url, **kwargs)

    async def post(self, url, **kwargs):
        if self.recorded_headers is not None:
            self.recorded_headers.append(("POST", url, dict(self.headers)))
        return self.handler("POST", url, **kwargs)

    def stream(self, method, url, **kwargs):
        if self.recorded_headers is not None:
            self.recorded_headers.append((f"STREAM:{method}", url, dict(self.headers)))
        resp = self.handler(method, url, **kwargs)

        class _Ctx:
            async def __aenter__(self_inner):
                return resp

            async def __aexit__(self_inner, exc_type, exc, tb):
                return False

        return _Ctx()


def _node(node_id, url, status="active"):
    return types.SimpleNamespace(id=node_id, url=url, status=status)


class ObservabilityTests(unittest.TestCase):
    def test_json_formatter_outputs_structured_fields_and_redacts_secrets(self):
        mod = load_coordinator_module({
            "INTERNAL_AUTH_REQUIRED": "true",
            "INTERNAL_API_TOKEN": TEST_TOKEN,
        })
        formatter = mod.JsonLogFormatter("coordinator")

        record = logging.LogRecord(
            name="coordinator",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="Event with token=%s and dsn=%s\r\nforged=true",
            args=(TEST_TOKEN, TEST_DSN),
            exc_info=None,
        )
        record.event = "test_event"
        record.file_id = "file-123"
        record.chunk_id = "file-123_0"
        record.node_id = "node-1"
        record.duration_ms = 12.34
        record.outcome = "success"
        record.fields = {
            "X-Internal-Token": TEST_TOKEN,
            "password": "my-db-password",
            "note": "safe\nline",
        }

        with mod.request_id_scope("req-abc-123"):
            raw = formatter.format(record)

        parsed = json.loads(raw)
        self.assertEqual(parsed["service"], "coordinator")
        self.assertEqual(parsed["severity"], "INFO")
        self.assertEqual(parsed["event"], "test_event")
        self.assertEqual(parsed["request_id"], "req-abc-123")
        self.assertEqual(parsed["file_id"], "file-123")
        self.assertEqual(parsed["chunk_id"], "file-123_0")
        self.assertEqual(parsed["node_id"], "node-1")
        self.assertEqual(parsed["duration_ms"], 12.34)
        self.assertEqual(parsed["outcome"], "success")
        self.assertTrue(parsed["timestamp"].endswith("Z"))

        # No secret, DSN password, or raw CRLF injection may appear anywhere
        self.assertNotIn(TEST_TOKEN, raw)
        self.assertNotIn("s3cr3tPass", raw)
        self.assertNotIn("my-db-password", raw)
        self.assertNotIn("\n", raw)
        self.assertNotIn("\r", raw)
        self.assertEqual(parsed["X-Internal-Token"], "[REDACTED]")
        self.assertEqual(parsed["password"], "[REDACTED]")

    def test_request_id_generation_validation_and_injection_prevention(self):
        mod = load_coordinator_module()
        client = TestClient(mod.app)
        self.addCleanup(client.close)

        # Missing header -> generated 32-char hex ID
        r_missing = client.get("/health")
        gen_id = r_missing.headers.get("x-request-id")
        self.assertIsNotNone(gen_id)
        self.assertRegex(gen_id, r"^[a-f0-9]{32}$")

        # Valid incoming ID -> echoed unchanged
        r_valid = client.get("/health", headers={"X-Request-ID": "trace-01.ok_9"})
        self.assertEqual(r_valid.headers.get("x-request-id"), "trace-01.ok_9")

        # Invalid/malformed/oversized IDs -> replaced safely
        for bad_id in ("bad id with spaces", "x" * 65, "../evil", "semi;colon"):
            with self.subTest(bad_id=bad_id):
                r_bad = client.get("/health", headers={"X-Request-ID": bad_id})
                returned = r_bad.headers.get("x-request-id")
                self.assertNotEqual(returned, bad_id)
                self.assertRegex(returned, r"^[a-f0-9]{32}$")

        # Direct unit check for CRLF injection attempt
        sanitized = mod._sanitize_request_id("abc\r\nforged")
        self.assertNotIn("\r", sanitized)
        self.assertNotIn("\n", sanitized)
        self.assertRegex(sanitized, r"^[a-f0-9]{32}$")

    def test_request_id_and_auth_header_propagated_to_storage_node_logs(self):
        with tempfile.TemporaryDirectory(prefix="dfs_obs_e2e_") as tmp:
            dir1 = Path(tmp) / "n1"
            dir2 = Path(tmp) / "n2"
            n1 = load_storage_node_module("obs-n1", dir1, {
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_TOKEN,
            })
            n2 = load_storage_node_module("obs-n2", dir2, {
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_TOKEN,
            })
            coord = load_coordinator_module({
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_TOKEN,
            })

            t1 = httpx.ASGITransport(app=n1.app)
            t2 = httpx.ASGITransport(app=n2.app)
            seen_req_ids = []

            async def route(request: httpx.Request) -> httpx.Response:
                seen_req_ids.append(request.headers.get("x-request-id"))
                if request.url.port == 9001:
                    return await t1.handle_async_request(request)
                return await t2.handle_async_request(request)

            transport = httpx.MockTransport(route)
            real_client = httpx.AsyncClient

            nodes = [_node("node-1", "http://node-1:9001"), _node("node-2", "http://node-2:9002")]
            db = mock.MagicMock()
            db.query.return_value = _FakeQuery(all_result=nodes)
            coord.app.dependency_overrides[coord.get_db] = lambda: (yield db)
            self.addCleanup(coord.app.dependency_overrides.clear)

            with mock.patch.object(
                coord.httpx,
                "AsyncClient",
                side_effect=lambda **kw: real_client(transport=transport, **kw),
            ), self.assertLogs(n1.logger.name, level=logging.INFO) as node_logs:
                client = TestClient(coord.app)
                try:
                    resp = client.post(
                        "/files",
                        headers={"X-Request-ID": "corr-upload-42"},
                        files={"file": ("obs.bin", b"observable-bytes", "application/octet-stream")},
                    )
                finally:
                    client.close()

            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.headers.get("x-request-id"), "corr-upload-42")
            self.assertEqual(seen_req_ids, ["corr-upload-42", "corr-upload-42"])

            formatter = n1.JsonLogFormatter("storage-node")
            formatted_lines = [formatter.format(r) for r in node_logs.records]
            parsed_events = [json.loads(line) for line in formatted_lines]
            self.assertTrue(
                any(
                    ev.get("event") == "chunk_upload_completed"
                    and ev.get("request_id") == "corr-upload-42"
                    and ev.get("outcome") == "success"
                    and "duration_ms" in ev
                    for ev in parsed_events
                )
            )
            for line in formatted_lines:
                self.assertNotIn(TEST_TOKEN, line)

    def test_storage_node_auth_rejection_logs_without_secret(self):
        with tempfile.TemporaryDirectory(prefix="dfs_obs_auth_") as tmp:
            node = load_storage_node_module("obs-auth", Path(tmp) / "chunks", {
                "INTERNAL_AUTH_REQUIRED": "true",
                "INTERNAL_API_TOKEN": TEST_TOKEN,
            })
            client = TestClient(node.app)
            self.addCleanup(client.close)

            with self.assertLogs(node.logger.name, level=logging.WARNING) as logs:
                r1 = client.get("/chunks", headers={"X-Request-ID": "bad-auth-1"})
                r2 = client.get(
                    "/chunks",
                    headers={"X-Request-ID": "bad-auth-2", "X-Internal-Token": "wrong-tok-999"},
                )

            self.assertEqual(r1.status_code, 401)
            self.assertEqual(r2.status_code, 403)
            formatter = node.JsonLogFormatter("storage-node")
            events = [json.loads(formatter.format(rec)) for rec in logs.records]
            self.assertEqual(events[0]["event"], "auth_rejected")
            self.assertEqual(events[0]["error_category"], "missing_token")
            self.assertEqual(events[0]["request_id"], "bad-auth-1")
            self.assertEqual(events[1]["event"], "auth_rejected")
            self.assertEqual(events[1]["error_category"], "invalid_token")
            self.assertEqual(events[1]["request_id"], "bad-auth-2")
            joined = "\n".join(json.dumps(e) for e in events)
            self.assertNotIn(TEST_TOKEN, joined)
            self.assertNotIn("wrong-tok-999", joined)

    def test_metrics_endpoint_tracks_successes_failures_and_node_statuses(self):
        mod = load_coordinator_module()
        mod.metrics.reset()

        nodes = [
            _node("node-1", "http://n1:9001", "active"),
            _node("node-2", "http://n2:9002", "inactive"),
        ]
        payload = b"metric-payload"
        sha = hashlib.sha256(payload).hexdigest()

        def handler(method, url, **kwargs):
            return _FakeResponse(200, content=payload, json_data={"chunks": []})

        # 1. Successful upload
        db_up_ok = mock.MagicMock()
        db_up_ok.query.return_value = _FakeQuery(all_result=nodes + [_node("node-3", "http://n3:9003", "active")])
        mod.app.dependency_overrides[mod.get_db] = lambda: (yield db_up_ok)
        client = TestClient(mod.app)
        self.addCleanup(client.close)
        self.addCleanup(mod.app.dependency_overrides.clear)

        with mock.patch.object(mod.httpx, "AsyncClient", side_effect=lambda **kw: _FakeAsyncClient(handler=handler, **kw)):
            ok_up = client.post("/files", files={"file": ("m.bin", payload, "application/octet-stream")})
        self.assertEqual(ok_up.status_code, 200)

        # 2. Failed upload (<2 active nodes -> 503)
        db_up_fail = mock.MagicMock()
        db_up_fail.query.return_value = _FakeQuery(all_result=[_node("node-1", "http://n1:9001", "active")])
        mod.app.dependency_overrides[mod.get_db] = lambda: (yield db_up_fail)
        fail_up = client.post("/files", files={"file": ("m2.bin", payload, "application/octet-stream")})
        self.assertEqual(fail_up.status_code, 503)

        # 3. Failed download (404) + repair cycle recorded
        db_dl_fail = mock.MagicMock()
        db_dl_fail.query.return_value = _FakeQuery(first_result=None)
        mod.app.dependency_overrides[mod.get_db] = lambda: (yield db_dl_fail)
        self.assertEqual(client.get("/files/missing").status_code, 404)

        # 4. Successful download
        db_dl_ok = mock.MagicMock()
        db_dl_ok.query.side_effect = lambda model: (
            _FakeQuery(first_result=types.SimpleNamespace(id="f1", filename="m.bin", size=len(payload)))
            if model is mod.FileMetadata
            else _FakeQuery(all_result=[types.SimpleNamespace(id="c1", chunk_number=0, size=len(payload), checksum=sha)])
            if model is mod.FileChunk
            else _FakeQuery(all_result=nodes)
            if model is mod.StorageNode
            else _FakeQuery(all_result=[types.SimpleNamespace(node_id="node-1", chunk_key="f1_0")])
        )
        mod.app.dependency_overrides[mod.get_db] = lambda: (yield db_dl_ok)
        with mock.patch.object(mod.httpx, "AsyncClient", side_effect=lambda **kw: _FakeAsyncClient(handler=handler, **kw)):
            self.assertEqual(client.get("/files/f1").status_code, 200)

        mod.metrics.record_repair_cycle(failures=1, duration_ms=42.5)

        # 5. Query /metrics
        db_m = mock.MagicMock()
        db_m.query.return_value = _FakeQuery(all_result=nodes)
        mod.app.dependency_overrides[mod.get_db] = lambda: (yield db_m)
        m_resp = client.get("/metrics")
        self.assertEqual(m_resp.status_code, 200)
        body = m_resp.json()
        self.assertEqual(body["service"], "coordinator")
        self.assertEqual(body["nodes"], {"active": 1, "inactive": 1, "total": 2})
        self.assertEqual(body["uploads"]["success"], 1)
        self.assertEqual(body["uploads"]["failure"], 1)
        self.assertEqual(body["uploads"]["active"], 0)
        self.assertEqual(body["downloads"]["success"], 1)
        self.assertEqual(body["downloads"]["failure"], 1)
        self.assertEqual(body["repair"]["cycles"], 1)
        self.assertEqual(body["repair"]["failures"], 1)
        self.assertGreaterEqual(body["storage_requests"]["total"], 2)


if __name__ == "__main__":
    unittest.main()
