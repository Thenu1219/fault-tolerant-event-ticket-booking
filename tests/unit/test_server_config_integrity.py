"""WI04–11: raw server membership integrity and unchanged valid settings."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from pydantic import ValidationError

from src.config import NodeConfig, load_config
from src.main import create_app


def members(size=3):
    return {f"node{i}": f"http://node{i}:8000" for i in range(1, size + 1)}


def config(mapping, node="node1"):
    return NodeConfig(node_id=node, cluster_members=mapping, db_path="data/node1.db")


class ConfigurationTests(unittest.TestCase):
    def load(self, raw, node="node1", db="data/node1.db"):
        env = {"NODE_ID": node, "CLUSTER_MEMBERS": raw, "DB_PATH": db}
        with patch.dict(os.environ, env, clear=True):
            try:
                return load_config()
            finally:
                self.assertEqual(dict(os.environ), env)

    def test_baseline_red_duplicate_membership(self):
        raw = '{"node1":"http://node1:8000","node1":"http://node1:8000","node2":"http://node2:8000","node3":"http://node3:8000"}'
        with self.assertRaises(ValueError):
            self.load(raw)

    def test_baseline_red_non_root(self):
        mapping = members()
        mapping["node2"] = "http://node2:8000/other"
        with self.assertRaises(ValidationError):
            config(mapping)

    def test_valid_configuration(self):
        for size in (3, 5):
            with self.subTest(size=size):
                mapping = members(size)
                loaded = self.load(json.dumps(mapping))
                self.assertEqual(loaded, config(mapping))
                self.assertEqual(loaded.cluster_members, mapping)
                self.assertEqual(loaded.node_id, "node1")
                self.assertEqual(loaded.db_path, Path("data/node1.db"))
                self.assertEqual(loaded.quorum_size, size // 2 + 1)
                self.assertEqual(loaded.peers, {k: v for k, v in mapping.items() if k != "node1"})
                self.assertEqual((loaded.heartbeat_interval_ms, loaded.election_timeout_min_ms,
                                  loaded.election_timeout_max_ms, loaded.rpc_timeout_ms),
                                 (150, 750, 1500, 300))
                loaded.cluster_members.clear()
                self.assertEqual(loaded.cluster_members, mapping)

    def test_invalid_environment(self):
        for raw in (
            r'{"node1":"http://node1","\u006eode1":"http://node4","node2":"http://node2","node3":"http://node3"}',
            '{"node1":"http://node1","node2":"http://node2","node3":"http://node3","node3":"http://node3"}',
            '{"node1":"http://node1","node2":NaN,"node3":"http://node3"}',
            '{"node1":"http://node1","node2":1,"node3":"http://node3"}',
            '{"node1":"http://node1","node2":{},"node3":"http://node3"}',
            '{', '{} {}', '\ufeff{}', '[]', 'null', '123',
            r'{"node1":"http://node1","node2":"http://node2","\ud800":"http://node3"}',
            r'{"node1":"http://node1","node2":"http://node2","node3":"http://\ud800"}',
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.load(raw)
        for raw in ("[]", "null", "123"):
            with self.subTest(raw=raw), self.assertRaises(ValidationError):
                self.load(raw)

    def test_valid_root_original_values(self):
        mapping = {"node1": "HTTP://Node1:8000/", "node2": "https://bücher.example:443/",
                   "node3": "http://[2001:0db8::1]:8080", " node4 ": "http://127.0.0.1:65535",
                   "节点": "http://example.com."}
        self.assertEqual(config(mapping).cluster_members, mapping)
        self.assertEqual(self.load(json.dumps(mapping)).cluster_members, mapping)
        self.assertEqual(config(mapping, " node4 ").node_id, " node4 ")

    def test_equivalent_origin_rejection(self):
        for left, right in (
            ("HTTP://node1:80/", "http://NODE1"),
            ("https://example.com.", "https://example.com:443/"),
            ("http://bücher.example", "http://xn--bcher-kva.example"),
            ("http://[2001:0db8::1]", "http://[2001:db8:0:0:0:0:0:1]:80/"),
        ):
            with self.subTest(left=left), self.assertRaises(ValidationError):
                config({"node1": left, "node2": right, "node3": "http://node3"})
        valid = {"node1": "http://example.com", "node2": "https://example.com", "node3": "http://example.com:81"}
        self.assertEqual(config(valid).cluster_members, valid)

    def test_invalid_direct(self):
        for key in ("", " ", "\ud800"):
            with self.subTest(key=repr(key)), self.assertRaises(ValidationError):
                config({"node1": "http://node1", "node2": "http://node2", key: "http://node3"})
        for address in ("http://node2?", "http://node2//", "http://@node2", "http://node2/..", "http://127.1"):
            mapping = members()
            mapping["node2"] = address
            with self.subTest(address=address), self.assertRaises(ValidationError):
                config(mapping)
        with self.assertRaises(ValidationError):
            config(members(), node="missing")

    def test_missing_configuration(self):
        for key in ("NODE_ID", "CLUSTER_MEMBERS", "DB_PATH"):
            env = {"NODE_ID": "node1", "CLUSTER_MEMBERS": json.dumps(members()), "DB_PATH": "db"}
            del env[key]
            with self.subTest(key=key), patch.dict(os.environ, env, clear=True), self.assertRaises(ValueError):
                load_config()


class StartupTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_config_precedes_database_creation(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "node.db"
            env = {"NODE_ID": "node1", "DB_PATH": str(path),
                   "CLUSTER_MEMBERS": '{"node1":"http://node1","node1":"http://node1","node2":"http://node2","node3":"http://node3"}'}
            app = create_app(enable_faults=False)
            with patch.dict(os.environ, env, clear=True), self.assertRaises(ValueError):
                async with app.router.lifespan_context(app):
                    self.fail("Invalid configuration started a runtime")
            self.assertFalse(path.exists())
            self.assertIsNone(getattr(app.state, "runtime", None))
