import asyncio
import hashlib
import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parent.parent
SHARED_NODE_FILE = REPO_ROOT / "storage-node" / "app" / "main.py"
DEFAULT_NODE1_CHUNK_DIR = REPO_ROOT / "storage-node" / "app" / "chunks"
NODE_CONFIGS = [
    ("node-1", {"NODE_ID": "node-1", "MAX_CHUNK_BYTES": "2097152"}),
    ("node-2", {"NODE_ID": "node-2", "MAX_CHUNK_BYTES": "2097152"}),
]
CONFIG_ENV_KEYS = ("NODE_ID", "CHUNK_DIR", "MAX_CHUNK_BYTES")


def load_shared_node_module(label: str, env_overrides: dict[str, str]):
    """Load the shared storage-node module cleanly with isolated env config."""
    clean_env = {k: v for k, v in os.environ.items() if k not in CONFIG_ENV_KEYS}
    clean_env.update(env_overrides)
    module_name = f"storage_node_shared_{label.replace('-', '_')}"

    with mock.patch.dict(os.environ, clean_env, clear=True):
        spec = importlib.util.spec_from_file_location(module_name, SHARED_NODE_FILE)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Could not load module from {SHARED_NODE_FILE}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


class StorageNodeContractTests(unittest.TestCase):
    def _make_env(self, label: str, base_env: dict[str, str]):
        temp_dir = tempfile.TemporaryDirectory(prefix=f"dfs_{label}_")
        chunk_dir = Path(temp_dir.name) / "chunks"
        env_patch = mock.patch.dict(
            os.environ,
            {**base_env, "CHUNK_DIR": str(chunk_dir)},
            clear=False,
        )
        env_patch.start()
        module = load_shared_node_module(label, {**base_env, "CHUNK_DIR": str(chunk_dir)})
        client = TestClient(module.app)

        self.addCleanup(temp_dir.cleanup)
        self.addCleanup(client.close)
        self.addCleanup(env_patch.stop)
        return module, client, chunk_dir

    def _leftover_tmp_files(self, chunk_dir: Path):
        if not chunk_dir.exists():
            return []
        return list(chunk_dir.glob("*.tmp"))

    def test_env_configuration_and_node1_defaults(self):
        # Defaults when NODE_ID, CHUNK_DIR, MAX_CHUNK_BYTES are unset
        module_default = load_shared_node_module("defaults", {})
        self.assertEqual(module_default.app.state.node_id, "node-1")
        self.assertEqual(module_default.app.title, "Distributed Storage Node (node-1)")
        self.assertEqual(module_default.app.state.max_chunk_bytes, 2 * 1024 * 1024)
        with mock.patch.dict(
            os.environ,
            {k: v for k, v in os.environ.items() if k not in CONFIG_ENV_KEYS},
            clear=True,
        ):
            self.assertEqual(module_default.get_chunk_dir(), DEFAULT_NODE1_CHUNK_DIR)

        # Explicit CHUNK_DIR env var drives storage without dependency_overrides
        with tempfile.TemporaryDirectory(prefix="dfs_env_override_") as tmp:
            custom_dir = Path(tmp) / "custom_chunks"
            env = {
                "NODE_ID": "node-2",
                "CHUNK_DIR": str(custom_dir),
                "MAX_CHUNK_BYTES": "1024",
            }
            with mock.patch.dict(os.environ, env, clear=False):
                mod = load_shared_node_module("env_override", env)
                self.assertEqual(mod.app.state.node_id, "node-2")
                self.assertEqual(mod.app.title, "Distributed Storage Node (node-2)")
                self.assertEqual(mod.app.state.max_chunk_bytes, 1024)
                self.assertEqual(mod.get_chunk_dir(), custom_dir)

        # Invalid configuration fails fast
        with self.assertRaises(RuntimeError):
            load_shared_node_module("empty_id", {"NODE_ID": "   "})
        with self.assertRaises(RuntimeError):
            load_shared_node_module("bad_max_nonint", {"MAX_CHUNK_BYTES": "abc"})
        with self.assertRaises(RuntimeError):
            load_shared_node_module("bad_max_zero", {"MAX_CHUNK_BYTES": "0"})

    def test_node_instances_are_isolated_by_chunk_dir(self):
        _, client1, dir1 = self._make_env("node-1", NODE_CONFIGS[0][1])
        chunk_id = "99999999_0"
        payload1 = b"only-on-node-1"

        self.assertEqual(
            client1.post(
                "/chunks",
                data={"chunk_id": chunk_id},
                files={"file": (chunk_id, payload1, "application/octet-stream")},
            ).status_code,
            200,
        )
        self.assertEqual(client1.get(f"/chunks/{chunk_id}").content, payload1)
        self.assertTrue((dir1 / chunk_id).is_file())

        _, client2, dir2 = self._make_env("node-2", NODE_CONFIGS[1][1])
        dir2.mkdir(parents=True, exist_ok=True)
        self.assertNotEqual(dir1, dir2)
        self.assertEqual(client2.get(f"/chunks/{chunk_id}").status_code, 404)
        self.assertEqual(client2.get("/health").json()["node_id"], "node-2")

    def test_chunk_round_trip_and_sha256(self):
        payload = b"distributed-storage-test-payload" * 100
        expected = hashlib.sha256(payload).hexdigest()
        chunk_id = "11111111-2222-3333-4444-555555555555_0"

        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                _, client, chunk_dir = self._make_env(label, base_env)

                post_resp = client.post(
                    "/chunks",
                    data={"chunk_id": chunk_id},
                    files={"file": (chunk_id, payload, "application/octet-stream")},
                )
                self.assertEqual(post_resp.status_code, 200)
                self.assertEqual(
                    post_resp.json(),
                    {"chunk_id": chunk_id, "size": len(payload), "sha256": expected},
                )
                self.assertEqual(self._leftover_tmp_files(chunk_dir), [])

                get_resp = client.get(f"/chunks/{chunk_id}")
                self.assertEqual(get_resp.status_code, 200)
                self.assertEqual(get_resp.content, payload)

                del_resp = client.delete(f"/chunks/{chunk_id}")
                self.assertEqual(del_resp.status_code, 200)
                self.assertEqual(
                    del_resp.json(),
                    {"message": "Chunk deleted", "chunk_id": chunk_id},
                )

                # Idempotent delete and 404 after delete
                self.assertEqual(client.delete(f"/chunks/{chunk_id}").status_code, 200)
                self.assertEqual(client.get(f"/chunks/{chunk_id}").status_code, 404)

    def test_expected_checksum_validation_preserves_existing_chunk(self):
        original = b"original-good-data"
        updated = b"new-updated-data"
        original_hash = hashlib.sha256(original).hexdigest()
        updated_hash = hashlib.sha256(updated).hexdigest()
        chunk_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_1"

        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                _, client, chunk_dir = self._make_env(label, base_env)

                resp = client.post(
                    "/chunks",
                    data={"chunk_id": chunk_id, "expected_checksum": original_hash.upper()},
                    files={"file": (chunk_id, original, "application/octet-stream")},
                )
                self.assertEqual(resp.status_code, 200)

                # Mismatched expected checksum must fail without corrupting original
                bad_resp = client.post(
                    "/chunks",
                    data={"chunk_id": chunk_id, "expected_checksum": original_hash},
                    files={"file": (chunk_id, updated, "application/octet-stream")},
                )
                self.assertEqual(bad_resp.status_code, 400)
                self.assertEqual(self._leftover_tmp_files(chunk_dir), [])
                self.assertEqual(client.get(f"/chunks/{chunk_id}").content, original)

                # Malformed checksum string must fail with 400
                fmt_resp = client.post(
                    "/chunks",
                    data={"chunk_id": chunk_id, "expected_checksum": "not-a-sha256"},
                    files={"file": (chunk_id, updated, "application/octet-stream")},
                )
                self.assertEqual(fmt_resp.status_code, 400)
                self.assertEqual(self._leftover_tmp_files(chunk_dir), [])

                # Matching checksum succeeds atomically
                ok_resp = client.post(
                    "/chunks",
                    data={"chunk_id": chunk_id, "expected_checksum": updated_hash},
                    files={"file": (chunk_id, updated, "application/octet-stream")},
                )
                self.assertEqual(ok_resp.status_code, 200)
                self.assertEqual(client.get(f"/chunks/{chunk_id}").content, updated)

    def test_invalid_chunk_ids_rejected(self):
        invalid_ids = [
            "",
            "../escape",
            "a/b",
            "a\\b",
            ".hidden",
            "chunk.tmp",
            "CON",
            "a" * 129,
        ]

        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                _, client, chunk_dir = self._make_env(label, base_env)

                for bad_id in invalid_ids:
                    post_resp = client.post(
                        "/chunks",
                        data={"chunk_id": bad_id},
                        files={"file": ("x", b"data", "application/octet-stream")},
                    )
                    self.assertIn(post_resp.status_code, (400, 422), f"POST accepted {bad_id!r}")

                for bad_id in ["chunk.tmp", ".hidden", "CON", "a" * 129]:
                    self.assertEqual(client.get(f"/chunks/{bad_id}").status_code, 400)
                    self.assertEqual(client.delete(f"/chunks/{bad_id}").status_code, 400)

                self.assertEqual(self._leftover_tmp_files(chunk_dir), [])

    def test_in_directory_symlink_rejected_and_target_unchanged(self):
        target_id = "bbbbbbbb_0"
        symlink_id = "aaaaaaaa_0"
        original = b"protected-target-content"

        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                _, client, chunk_dir = self._make_env(label, base_env)
                chunk_dir.mkdir(parents=True, exist_ok=True)
                target_path = chunk_dir / target_id
                target_path.write_bytes(original)
                symlink_path = chunk_dir / symlink_id

                try:
                    symlink_path.symlink_to(target_path)
                except (OSError, NotImplementedError) as exc:
                    self.skipTest(f"Symlink creation unavailable on this platform: {exc}")

                post_resp = client.post(
                    "/chunks",
                    data={"chunk_id": symlink_id},
                    files={"file": (symlink_id, b"overwrite-attempt", "application/octet-stream")},
                )
                self.assertEqual(post_resp.status_code, 400)
                self.assertEqual(client.get(f"/chunks/{symlink_id}").status_code, 400)
                self.assertEqual(client.delete(f"/chunks/{symlink_id}").status_code, 400)
                self.assertEqual(target_path.read_bytes(), original)
                self.assertTrue(symlink_path.is_symlink())
                self.assertEqual(self._leftover_tmp_files(chunk_dir), [])

    def test_legacy_files_endpoints_removed(self):
        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                _, client, _ = self._make_env(label, base_env)

                self.assertEqual(
                    client.post(
                        "/files",
                        data={"file_id": "../evil"},
                        files={"file": ("evil.txt", b"x", "text/plain")},
                    ).status_code,
                    404,
                )
                self.assertEqual(client.get("/files/test").status_code, 404)
                self.assertEqual(client.delete("/files/test").status_code, 404)

    def test_chunk_payload_limit_enforced_and_preserves_existing(self):
        chunk_id = "abcdef01_0"
        original = b"keep-me"

        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                module, client, chunk_dir = self._make_env(label, base_env)
                module.app.state.max_chunk_bytes = 64

                self.assertEqual(
                    client.post(
                        "/chunks",
                        data={"chunk_id": chunk_id},
                        files={"file": (chunk_id, original, "application/octet-stream")},
                    ).status_code,
                    200,
                )

                # Exceeds exact MAX_CHUNK_BYTES (65 > 64) while fitting multipart overhead
                too_big = client.post(
                    "/chunks",
                    data={"chunk_id": chunk_id},
                    files={"file": (chunk_id, b"x" * 65, "application/octet-stream")},
                )
                self.assertEqual(too_big.status_code, 413)
                self.assertEqual(self._leftover_tmp_files(chunk_dir), [])
                self.assertEqual(client.get(f"/chunks/{chunk_id}").content, original)

    def test_request_size_limit_enforced_during_consumption(self):
        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                module, _, _ = self._make_env(label, base_env)
                module.app.state.max_chunk_bytes = 1024
                max_req = module.app.state.max_chunk_bytes + module.MULTIPART_OVERHEAD_BYTES

                async def run_streaming_asgi(headers, chunks):
                    consumed = 0
                    sent = []
                    idx = 0

                    async def receive():
                        nonlocal consumed, idx
                        if idx >= len(chunks):
                            return {"type": "http.request", "body": b"", "more_body": False}
                        body = chunks[idx]
                        idx += 1
                        consumed += len(body)
                        return {
                            "type": "http.request",
                            "body": body,
                            "more_body": idx < len(chunks),
                        }

                    async def send(message):
                        sent.append(message)

                    scope = {
                        "type": "http",
                        "asgi": {"version": "3.0"},
                        "http_version": "1.1",
                        "method": "POST",
                        "scheme": "http",
                        "path": "/chunks",
                        "raw_path": b"/chunks",
                        "query_string": b"",
                        "headers": headers,
                        "app": module.app,
                    }
                    await module.app(scope, receive, send)
                    return consumed, sent

                # Case 1: Oversized Content-Length rejected before reading any body
                consumed, sent = asyncio.run(
                    run_streaming_asgi(
                        [(b"content-length", str(max_req + 1).encode("ascii"))],
                        [b"a" * 1024],
                    )
                )
                self.assertEqual(sent[0]["status"], 413)
                self.assertEqual(consumed, 0)

                # Case 2: Invalid Content-Length rejected with 400
                consumed, sent = asyncio.run(
                    run_streaming_asgi(
                        [(b"content-length", b"-5")],
                        [b"a" * 10],
                    )
                )
                self.assertEqual(sent[0]["status"], 400)
                self.assertEqual(consumed, 0)

                # Case 3: No Content-Length (chunked valid multipart stream) stops reading before full body
                preamble = (
                    b"--abc\r\n"
                    b'Content-Disposition: form-data; name="chunk_id"\r\n\r\n'
                    b"abcd_0\r\n"
                    b"--abc\r\n"
                    b'Content-Disposition: form-data; name="file"; filename="abcd_0"\r\n'
                    b"Content-Type: application/octet-stream\r\n\r\n"
                )
                epilogue = b"\r\n--abc--\r\n"
                stream_chunks = [preamble] + [b"z" * 16384 for _ in range(20)] + [epilogue]
                consumed, sent = asyncio.run(
                    run_streaming_asgi(
                        [(b"content-type", b"multipart/form-data; boundary=abc")],
                        stream_chunks,
                    )
                )
                self.assertEqual(sent[0]["status"], 413)
                self.assertLess(consumed, sum(len(c) for c in stream_chunks))

    def test_windows_permission_error_retry_and_clean_failure(self):
        chunk_id = "12345678_0"
        initial = b"initial-stable"
        replacement = b"replacement-data"

        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                module, client, chunk_dir = self._make_env(label, base_env)
                self.assertEqual(
                    client.post(
                        "/chunks",
                        data={"chunk_id": chunk_id},
                        files={"file": (chunk_id, initial, "application/octet-stream")},
                    ).status_code,
                    200,
                )

                # Transient PermissionError recovers on retry
                real_replace = module.os.replace
                calls = {"count": 0}

                def flaky_replace(src, dst):
                    calls["count"] += 1
                    if calls["count"] < 3:
                        raise PermissionError("temporarily locked")
                    return real_replace(src, dst)

                with mock.patch.object(module.os, "replace", side_effect=flaky_replace), \
                     mock.patch.object(module.time, "sleep"):
                    resp = client.post(
                        "/chunks",
                        data={"chunk_id": chunk_id},
                        files={"file": (chunk_id, replacement, "application/octet-stream")},
                    )
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(calls["count"], 3)
                self.assertEqual(client.get(f"/chunks/{chunk_id}").content, replacement)

                # Persistent PermissionError returns 503, cleans .tmp, preserves data
                with mock.patch.object(module.os, "replace", side_effect=PermissionError("locked")), \
                     mock.patch.object(module.time, "sleep"):
                    fail_resp = client.post(
                        "/chunks",
                        data={"chunk_id": chunk_id},
                        files={"file": (chunk_id, b"new-fail-data", "application/octet-stream")},
                    )
                self.assertEqual(fail_resp.status_code, 503)
                self.assertEqual(self._leftover_tmp_files(chunk_dir), [])
                self.assertEqual(client.get(f"/chunks/{chunk_id}").content, replacement)

    def test_health_endpoint_checks_chunk_dir(self):
        for label, base_env in NODE_CONFIGS:
            with self.subTest(node=label):
                module, client, chunk_dir = self._make_env(label, base_env)

                # Missing directory is not ready (does not auto-create during probe)
                missing = client.get("/health")
                self.assertEqual(missing.status_code, 503)
                self.assertFalse(chunk_dir.exists())

                chunk_dir.mkdir(parents=True, exist_ok=True)
                ok = client.get("/health")
                self.assertEqual(ok.status_code, 200)
                self.assertEqual(ok.json()["status"], "healthy")
                self.assertEqual(ok.json()["node_id"], label)

                # Point CHUNK_DIR at a regular file to trigger 503
                bad_path = chunk_dir.parent / "not_a_dir"
                bad_path.write_text("file", encoding="utf-8")
                with mock.patch.dict(os.environ, {"CHUNK_DIR": str(bad_path)}, clear=False):
                    bad = client.get("/health")
                    self.assertEqual(bad.status_code, 503)


if __name__ == "__main__":
    unittest.main()
