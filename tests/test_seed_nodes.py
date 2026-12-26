import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

from sqlalchemy.exc import IntegrityError

REPO_ROOT = Path(__file__).resolve().parent.parent
SEED_FILE = REPO_ROOT / "coordinator" / "seed_nodes.py"


def load_seed_module():
    spec = importlib.util.spec_from_file_location("seed_nodes_isolated", SEED_FILE)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load {SEED_FILE}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeNode:
    def __init__(self, id: str, url: str, status: str = "active"):
        self.id = id
        self.url = url
        self.status = status


class _FakeSession:
    def __init__(self, initial_nodes=None, fail_commit_once: bool = False):
        self.nodes: list[_FakeNode] = list(initial_nodes or [])
        self._pending: list[_FakeNode] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.fail_commit_once = fail_commit_once

    def query(self, _model):
        session = self

        class _Q:
            def all(self):
                return list(session.nodes)

        return _Q()

    def add(self, obj):
        self._pending.append(obj)

    def commit(self):
        self.commits += 1
        if self.fail_commit_once:
            self.fail_commit_once = False
            raise IntegrityError("INSERT", {}, Exception("concurrent duplicate"))
        self.nodes.extend(self._pending)
        self._pending.clear()

    def rollback(self):
        self.rollbacks += 1
        self._pending.clear()

    def close(self):
        self.closed = True


class SeedNodesTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_seed_module()

    def test_default_localhost_urls(self):
        clean = {
            k: v
            for k, v in os.environ.items()
            if k not in ("SEED_NODE_1_URL", "SEED_NODE_2_URL", "SEED_NODE_3_URL")
        }
        with mock.patch.dict(os.environ, clean, clear=True):
            specs = self.mod.get_seed_node_specs()
        self.assertEqual(
            specs,
            [
                ("node-1", "http://127.0.0.1:9001"),
                ("node-2", "http://127.0.0.1:9002"),
            ],
        )

    def test_custom_docker_dns_urls_and_validation(self):
        env = {
            "SEED_NODE_1_URL": "http://storage-node-1:9001/",
            "SEED_NODE_2_URL": "http://storage-node-2:9002/",
        }
        with mock.patch.dict(os.environ, env, clear=False):
            specs = self.mod.get_seed_node_specs()
        self.assertEqual(
            specs,
            [
                ("node-1", "http://storage-node-1:9001"),
                ("node-2", "http://storage-node-2:9002"),
            ],
        )

        # Duplicate configured URLs rejected
        with mock.patch.dict(
            os.environ,
            {
                "SEED_NODE_1_URL": "http://storage-node-1:9001",
                "SEED_NODE_2_URL": "http://storage-node-1:9001/",
            },
            clear=False,
        ):
            with self.assertRaises(ValueError):
                self.mod.get_seed_node_specs()

        # Invalid URL rejected
        with mock.patch.dict(os.environ, {"SEED_NODE_1_URL": "ftp://bad:9001"}, clear=False):
            with self.assertRaises(ValueError):
                self.mod.get_seed_node_specs()

    def test_running_seed_twice_is_idempotent_and_preserves_status(self):
        session = _FakeSession()
        specs = [
            ("node-1", "http://storage-node-1:9001"),
            ("node-2", "http://storage-node-2:9002"),
        ]

        first = self.mod.seed_nodes(session=session, node_specs=specs, node_model=_FakeNode)
        self.assertEqual(first, {"created": ["node-1", "node-2"], "unchanged": [], "conflicts": []})
        self.assertEqual(len(session.nodes), 2)

        # Simulate node-2 later being marked inactive by health checks
        session.nodes[1].status = "inactive"
        commits_after_first = session.commits

        second = self.mod.seed_nodes(session=session, node_specs=specs, node_model=_FakeNode)
        self.assertEqual(second, {"created": [], "unchanged": ["node-1", "node-2"], "conflicts": []})
        self.assertEqual(len(session.nodes), 2)
        self.assertEqual(session.commits, commits_after_first)
        self.assertEqual(session.nodes[1].status, "inactive")

    def test_conflicts_by_id_or_url_are_reported_without_overwriting(self):
        # Conflict 1: same ID, different URL
        s_id_conflict = _FakeSession([
            _FakeNode("node-1", "http://127.0.0.1:9001", status="inactive"),
        ])
        specs = [
            ("node-1", "http://storage-node-1:9001"),
            ("node-2", "http://storage-node-2:9002"),
        ]
        res1 = self.mod.seed_nodes(session=s_id_conflict, node_specs=specs, node_model=_FakeNode)
        self.assertEqual(res1["created"], ["node-2"])
        self.assertEqual(len(res1["conflicts"]), 1)
        self.assertIn("node-1", res1["conflicts"][0])
        self.assertEqual(s_id_conflict.nodes[0].url, "http://127.0.0.1:9001")
        self.assertEqual(s_id_conflict.nodes[0].status, "inactive")

        # Conflict 2: different ID already holds target URL
        s_url_conflict = _FakeSession([
            _FakeNode("custom-node", "http://storage-node-1:9001", status="active"),
        ])
        res2 = self.mod.seed_nodes(session=s_url_conflict, node_specs=specs, node_model=_FakeNode)
        self.assertEqual(res2["created"], ["node-2"])
        self.assertEqual(len(res2["conflicts"]), 1)
        self.assertIn("custom-node", res2["conflicts"][0])
        self.assertEqual(s_url_conflict.nodes[0].id, "custom-node")

    def test_owned_session_closed_on_success_and_error(self):
        fake_session = _FakeSession()
        fake_db_mod = types.ModuleType("app.database")
        fake_db_mod.SessionLocal = mock.MagicMock(return_value=fake_session)
        fake_models_mod = types.ModuleType("app.models")
        fake_models_mod.StorageNode = _FakeNode
        fake_app_pkg = types.ModuleType("app")

        saved = {k: sys.modules.get(k) for k in ("app", "app.database", "app.models")}
        sys.modules["app"] = fake_app_pkg
        sys.modules["app.database"] = fake_db_mod
        sys.modules["app.models"] = fake_models_mod
        try:
            res = self.mod.seed_nodes(
                node_specs=[("node-1", "http://127.0.0.1:9001"), ("node-2", "http://127.0.0.1:9002")]
            )
            self.assertEqual(res["created"], ["node-1", "node-2"])
            self.assertTrue(fake_session.closed)

            # Error path also rolls back and closes session
            bad_session = _FakeSession()
            bad_session.query = mock.MagicMock(side_effect=RuntimeError("db down"))
            fake_db_mod.SessionLocal.return_value = bad_session
            with self.assertRaises(RuntimeError):
                self.mod.seed_nodes(node_specs=[("node-1", "http://127.0.0.1:9001")])
            self.assertEqual(bad_session.rollbacks, 1)
            self.assertTrue(bad_session.closed)
        finally:
            for k, v in saved.items():
                if v is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v

    def test_concurrent_integrity_error_handled_without_crash(self):
        session = _FakeSession(fail_commit_once=True)
        res = self.mod.seed_nodes(
            session=session,
            node_specs=[("node-1", "http://127.0.0.1:9001")],
            node_model=_FakeNode,
        )
        self.assertEqual(session.rollbacks, 1)
        self.assertEqual(len(res["conflicts"]), 1)

    def test_optional_third_node_unset_or_empty_preserves_two_nodes(self):
        base_env = {
            k: v
            for k, v in os.environ.items()
            if k not in ("SEED_NODE_1_URL", "SEED_NODE_2_URL", "SEED_NODE_3_URL")
        }
        expected_two = [
            ("node-1", "http://127.0.0.1:9001"),
            ("node-2", "http://127.0.0.1:9002"),
        ]
        for value in (None, "", "   "):
            with self.subTest(seed_node_3_url=value):
                env = dict(base_env)
                if value is not None:
                    env["SEED_NODE_3_URL"] = value
                with mock.patch.dict(os.environ, env, clear=True):
                    self.assertEqual(self.mod.get_seed_node_specs(), expected_two)

    def test_optional_third_node_configured_and_distinct_validation(self):
        env = {
            "SEED_NODE_1_URL": "http://storage-node-1:9001/",
            "SEED_NODE_2_URL": "http://storage-node-2:9002/",
            "SEED_NODE_3_URL": " http://storage-node-3:9003/ ",
        }
        with mock.patch.dict(os.environ, env, clear=False):
            specs = self.mod.get_seed_node_specs()
        self.assertEqual(
            specs,
            [
                ("node-1", "http://storage-node-1:9001"),
                ("node-2", "http://storage-node-2:9002"),
                ("node-3", "http://storage-node-3:9003"),
            ],
        )

        # Duplicate matching node-1 rejected
        with mock.patch.dict(
            os.environ,
            {**env, "SEED_NODE_3_URL": "http://storage-node-1:9001"},
            clear=False,
        ):
            with self.assertRaises(ValueError):
                self.mod.get_seed_node_specs()

        # Duplicate matching node-2 rejected
        with mock.patch.dict(
            os.environ,
            {**env, "SEED_NODE_3_URL": "http://storage-node-2:9002"},
            clear=False,
        ):
            with self.assertRaises(ValueError):
                self.mod.get_seed_node_specs()

        # Invalid URL rejected
        with mock.patch.dict(
            os.environ,
            {**env, "SEED_NODE_3_URL": "http://storage-node-3:9003/api"},
            clear=False,
        ):
            with self.assertRaises(ValueError):
                self.mod.get_seed_node_specs()

    def test_three_node_seed_creates_node_3_and_is_idempotent(self):
        session = _FakeSession()
        specs = [
            ("node-1", "http://storage-node-1:9001"),
            ("node-2", "http://storage-node-2:9002"),
            ("node-3", "http://storage-node-3:9003"),
        ]

        first = self.mod.seed_nodes(session=session, node_specs=specs, node_model=_FakeNode)
        self.assertEqual(
            first,
            {"created": ["node-1", "node-2", "node-3"], "unchanged": [], "conflicts": []},
        )
        self.assertEqual(len(session.nodes), 3)
        self.assertEqual(session.nodes[2].id, "node-3")
        self.assertEqual(session.nodes[2].url, "http://storage-node-3:9003")
        self.assertEqual(session.nodes[2].status, "active")

        commits_after_first = session.commits
        second = self.mod.seed_nodes(session=session, node_specs=specs, node_model=_FakeNode)
        self.assertEqual(
            second,
            {"created": [], "unchanged": ["node-1", "node-2", "node-3"], "conflicts": []},
        )
        self.assertEqual(len(session.nodes), 3)
        self.assertEqual(session.commits, commits_after_first)

    def test_main_returns_nonzero_on_conflict(self):
        with mock.patch.object(
            self.mod,
            "seed_nodes",
            return_value={"created": [], "unchanged": ["node-1"], "conflicts": ["bad"]},
        ):
            self.assertEqual(self.mod.main(), 1)
        with mock.patch.object(
            self.mod,
            "seed_nodes",
            return_value={"created": ["node-1"], "unchanged": [], "conflicts": []},
        ):
            self.assertEqual(self.mod.main(), 0)


if __name__ == "__main__":
    unittest.main()
