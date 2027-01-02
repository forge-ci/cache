"""A release that only raises the project's own version has the same dependencies."""

from __future__ import annotations

import unittest

from cachelib.fingerprint import LockfileError, cargo_dependencies

LOCK = """version = 4

[[package]]
name = "app"
version = "0.9.71"
dependencies = ["app-core 0.9.71", "serde"]

[[package]]
name = "app-core"
version = "0.9.71"

[[package]]
name = "app-core"
version = "2.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "bb"

[[package]]
name = "serde"
version = "1.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "aa"
"""
BASE = cargo_dependencies(LOCK.encode())


class CargoDependenciesTest(unittest.TestCase):
    def test_own_version_bump_changes_nothing(self) -> None:
        bumped = LOCK.replace("0.9.71", "0.9.72")
        self.assertNotEqual(bumped, LOCK)
        self.assertEqual(cargo_dependencies(bumped.encode()), BASE)

    def test_every_real_change_counts(self) -> None:
        for old, new in (
            ('version = "1.0.0"', 'version = "1.0.1"'),
            ('checksum = "aa"', 'checksum = "ac"'),
            ("registry+https://github.com/rust-lang", "registry+https://example.com"),
            ('["app-core 0.9.71", "serde"]', '["app-core 0.9.71"]'),
            ('["app-core 0.9.71", "serde"]', '["app-core 2.0.0", "serde"]'),
            ('name = "serde"', 'name = "serde_core"'),
        ):
            with self.subTest(new=new):
                self.assertIn(old, LOCK)
                self.assertNotEqual(cargo_dependencies(LOCK.replace(old, new).encode()), BASE)

    def test_an_unreadable_lockfile_is_an_error(self) -> None:
        for data in (
            b"",
            b"not toml [",
            b"version = 4",
            b"package = [1]",
            b'[[package]]\nname = "x"',
            b"\xff",
        ):
            with self.subTest(data=data), self.assertRaises(LockfileError):
                cargo_dependencies(data)


if __name__ == "__main__":
    unittest.main()
