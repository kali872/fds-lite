"""Configuration and cleanup checks; these do not require a Redis server."""

import contextlib
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

from services.state.check_connection import verify_connection
from services.state.redis_client import create_redis_client


class ConfigurationTests(unittest.TestCase):
    def settings(self, text, environ=None):
        with TemporaryDirectory() as directory:
            env = Path(directory) / ".env"
            env.write_text(text, encoding="utf-8")
            client = create_redis_client(env, environ=environ or {})
            try:
                return dict(client.connection_pool.connection_kwargs)
            finally:
                client.close()

    def test_host_port_and_literal_password(self):
        config = self.settings(
            "REDIS_PASSWORD='dummy${literal}'\nREDIS_HOST_PORT=17379\n"
        )
        self.assertEqual(config["host"], "127.0.0.1")
        self.assertEqual(config["port"], 17379)
        self.assertEqual(config["password"], "dummy${literal}")

    def test_container_environment_overrides_file(self):
        config = self.settings(
            "REDIS_PASSWORD=dummy-file\nREDIS_HOST_PORT=16379\n",
            {"REDIS_HOST": "redis", "REDIS_PASSWORD": "dummy-env"},
        )
        self.assertEqual(config["host"], "redis")
        self.assertEqual(config["port"], 6379)
        self.assertEqual(config["password"], "dummy-env")

    def test_explicit_port_override(self):
        config = self.settings(
            "REDIS_PASSWORD=dummy\n",
            {"REDIS_HOST": "redis", "REDIS_PORT": "6380"},
        )
        self.assertEqual(config["port"], 6380)

    def test_missing_password_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "REDIS_PASSWORD"):
            self.settings("REDIS_HOST_PORT=16379\n")

    def test_invalid_port_and_database_are_rejected(self):
        for setting in ["REDIS_PORT=0", "REDIS_PORT=65536", "REDIS_PORT=no", "REDIS_DB=-1"]:
            with self.subTest(setting=setting), self.assertRaises(ValueError):
                self.settings("REDIS_PASSWORD=dummy\n" + setting + "\n")


class StudyKeyTests(unittest.TestCase):
    def test_read_failure_still_cleans_own_key(self):
        client = Mock()
        client.ping.return_value = True
        client.set.return_value = True
        client.get.return_value = "wrong-value"
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(RuntimeError):
            verify_connection(client)
        key = client.set.call_args.args[0]
        self.assertTrue(key.startswith("study:c:connection:"))
        self.assertEqual(client.set.call_args.kwargs, {"nx": True, "ex": 60})
        client.delete.assert_called_once_with(key)

    def test_key_collision_does_not_delete_existing_key(self):
        client = Mock()
        client.ping.return_value = True
        client.set.return_value = False
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(RuntimeError):
            verify_connection(client)
        client.delete.assert_not_called()


if __name__ == "__main__":
    unittest.main()
