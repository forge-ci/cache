"""Environment manifest (`docs/env.json`) and typed `cachelib._env` contract."""

from __future__ import annotations

import json
import os
import unittest
from enum import Enum
from pathlib import Path

from cachelib._env import EnvKey, child_env, get_env, get_env_flag, get_env_int, set_env
from cachelib.manifest import LayerKind
from cachelib.sessions import EventOutcome, SessionOp, SessionStatus
from cachelib.store import RegistryScheme

ENV_JSON = Path(__file__).resolve().parent.parent / "docs" / "env.json"


class EnvManifestTest(unittest.TestCase):
    def test_docs_env_json_exists_and_covers_all_env_keys(self):
        doc = json.loads(ENV_JSON.read_text())
        keys = doc["keys"]
        names = {entry["name"] for entry in keys}
        for key in EnvKey:
            self.assertIn(key.value, names, f"{key.value} missing from docs/env.json")
        for entry in keys:
            for required in ("name", "symbol", "kind", "type", "owner", "visibility", "help"):
                self.assertIn(required, entry)
            self.assertIn("default", entry)
            self.assertEqual(entry["kind"], entry["type"])
            self.assertIn(entry["owner"], ("owned", "foreign"))
            self.assertIn(entry["visibility"], ("public", "internal"))

    def test_typed_env_helpers_and_child_env(self):
        saved = os.environ.get(EnvKey.CACHECTL_VERBOSE.value)
        saved_bytes = os.environ.get(EnvKey.CACHECTL_MAX_PUBLISH_BYTES.value)
        try:
            set_env(EnvKey.CACHECTL_VERBOSE, "true")
            self.assertTrue(get_env_flag(EnvKey.CACHECTL_VERBOSE))
            set_env(EnvKey.CACHECTL_VERBOSE, "0")
            self.assertFalse(get_env_flag(EnvKey.CACHECTL_VERBOSE))
            set_env(EnvKey.CACHECTL_MAX_PUBLISH_BYTES, "4096")
            self.assertEqual(get_env_int(EnvKey.CACHECTL_MAX_PUBLISH_BYTES, 1), 4096)
            self.assertEqual(get_env(EnvKey.CACHECTL_MAX_PUBLISH_BYTES), "4096")

            built = child_env({EnvKey.SOLDR_LINT_NO_CACHE: "1"})
            self.assertEqual(built[EnvKey.SOLDR_LINT_NO_CACHE.value], "1")
        finally:
            if saved is None:
                os.environ.pop(EnvKey.CACHECTL_VERBOSE.value, None)
            else:
                os.environ[EnvKey.CACHECTL_VERBOSE.value] = saved
            if saved_bytes is None:
                os.environ.pop(EnvKey.CACHECTL_MAX_PUBLISH_BYTES.value, None)
            else:
                os.environ[EnvKey.CACHECTL_MAX_PUBLISH_BYTES.value] = saved_bytes

    def test_domain_enums_are_plain_enums_not_strenum(self):
        for enum_cls in (
            EnvKey,
            LayerKind,
            SessionStatus,
            SessionOp,
            EventOutcome,
            RegistryScheme,
        ):
            self.assertTrue(issubclass(enum_cls, Enum))
            self.assertFalse(issubclass(enum_cls, str), f"{enum_cls.__name__} must not be StrEnum")


if __name__ == "__main__":
    unittest.main()
