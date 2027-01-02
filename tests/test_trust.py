"""Bytes are checked before use, and nothing in use is deleted."""

from __future__ import annotations

import hashlib
import http.server
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

import cache_server
from cachelib._env import EnvKey, child_env
from cachelib.client import CacheClient, Layer, LayerMismatch
from cachelib.fingerprint import DependencyInputs, Fingerprint, Setting
from cachelib.manifest import FULL, Key
from cachelib.sessions import SessionLog
from cachelib.store import FileStore
from cachelib.store_lock import StoreInUse, hold_store
from tests.test_reuse import DAY, HOUR, FakeClock
from tests.test_store import layer

ROOT = Path(__file__).resolve().parent.parent
KEY = ("forge-ci/soldr", "release", "linux-x64")
IDENTITY = "rustc1.100.0-linux-x64-release"
PAYLOAD = b"compiled-dependencies" * 4000
FP = Fingerprint.of(DependencyInputs(b"serde 1", "1.100.0", "linux", (Setting("p", "release"),)))


class LocalServerTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.clock = FakeClock()
        self.start()

    def start(self) -> None:
        self.state = cache_server.State(
            self.root / "store", self.root / "sqlite.db", clock=self.clock
        )
        self.server = cache_server.make_server(self.state)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.client = CacheClient("http://127.0.0.1:%d" % self.server.server_address[1])

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def tearDown(self):
        self.stop()
        self._tmp.cleanup()

    def open(self) -> str:
        return self.client.open(*KEY, IDENTITY)

    def publish(self, data: bytes, fingerprint: Fingerprint | None = None) -> str:
        session = self.open()
        digest = self.client.publish(session, data, fingerprint).digest
        self.client.close(session)
        return digest

    def damage(self, digest: str) -> None:
        """Same size, other bytes, and the old file time back: the quiet kind."""
        path = self.state.store().blob_path(digest)
        before = path.stat()
        data = bytearray(path.read_bytes())
        data[len(data) // 2] ^= 1
        path.write_bytes(data)
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))

    def seqs(self) -> list[int]:
        return [m.seq for m in self.state.store().entries(Key(*KEY))]


class VerifiedRestoreTest(LocalServerTest):
    def test_a_good_chain_appears_complete_under_its_final_name(self):
        for data in (PAYLOAD, PAYLOAD + b"2"):
            self.publish(data)
        target = self.root / "restored"
        decision = self.client.fetch(self.open(), target)
        self.assertTrue(decision.hit)
        self.assertEqual(
            [path.read_bytes() for path in sorted(target.iterdir())], [PAYLOAD, PAYLOAD + b"2"]
        )

    def test_one_damaged_layer_makes_the_whole_restore_a_miss(self):
        self.publish(PAYLOAD)
        self.damage(self.publish(PAYLOAD + b"2"))
        work = self.root / "work"
        work.mkdir()
        decision = self.client.fetch(self.open(), work / "restored")
        self.assertFalse(decision.hit)
        self.assertEqual(decision.layers, [])
        self.assertIn("s000002", decision.reason)
        self.assertEqual(list(work.iterdir()), [], "nothing partial may remain")

    def test_a_mismatch_leaves_an_existing_file_alone(self):
        digest = self.publish(PAYLOAD)
        self.damage(digest)
        target = self.root / "work" / "layer"
        target.parent.mkdir()
        target.write_bytes(b"previous")
        with self.assertRaises(LayerMismatch):
            self.client.download(Layer(1, digest, len(PAYLOAD), FULL), target)
        self.assertEqual(target.read_bytes(), b"previous")
        self.assertEqual(list(target.parent.iterdir()), [target])

    def test_a_digest_that_is_none_is_refused_before_any_request(self):
        client = CacheClient("http://127.0.0.1:1", timeout=1)
        for digest in ("../../etc/passwd", "sha256:abc", ""):
            with self.assertRaises(LayerMismatch):
                client.download(Layer(1, digest, 1, FULL), self.root / "x")


class EndlessHandler(http.server.BaseHTTPRequestHandler):
    """Sends without end, with no Content-Length, until the client hangs up."""

    sent = 0

    def do_GET(self) -> None:
        self.send_response(200)
        self.end_headers()
        try:
            while type(self).sent < 1 << 30:
                self.wfile.write(bytes(1 << 16))
                type(self).sent += 1 << 16
        except OSError:
            pass

    def log_message(self, format: str, *args: object) -> None:
        pass


class OversizedBodyTest(unittest.TestCase):
    def test_the_download_stops_at_the_declared_size(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), EndlessHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                client = CacheClient("http://127.0.0.1:%d" % server.server_address[1])
                digest = "sha256:" + hashlib.sha256(b"").hexdigest()
                with self.assertRaises(LayerMismatch):
                    client.download(Layer(1, digest, 1000, FULL), Path(tmp) / "layer")
                self.assertEqual(list(Path(tmp).iterdir()), [])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
        self.assertLess(EndlessHandler.sent, 64 << 20)


class DamagedBlobTest(LocalServerTest):
    def has(self) -> bool:
        session = self.open()
        answer = self.client.has(session, FP)
        self.client.close(session)
        return answer

    def test_a_damaged_blob_is_not_present_and_the_next_upload_repairs_it(self):
        digest = self.publish(PAYLOAD, FP)
        self.assertTrue(self.has())
        self.damage(digest)
        self.assertFalse(self.has())
        session = self.open()
        self.assertIsNotNone(self.client.publish_if_needed(session, FP, lambda: PAYLOAD))
        self.assertTrue(self.has())
        self.assertTrue(self.client.fetch(session, self.root / "restored").hit)

    def test_damage_from_before_a_restart_is_found(self):
        digest = self.publish(PAYLOAD, FP)
        self.stop()
        self.damage(digest)
        self.start()
        self.assertFalse(self.has())

    def test_a_damaged_base_is_not_built_upon(self):
        base = self.publish(PAYLOAD)
        self.publish(PAYLOAD + b"2", FP)
        self.damage(base)
        self.assertFalse(self.has())
        self.publish(PAYLOAD + b"3", FP)
        decision = self.client.fetch(self.open(), self.root / "restored")
        self.assertTrue(decision.hit, decision.reason)
        self.assertEqual([entry.seq for entry in decision.layers], [3])

    def test_an_intact_blob_is_hashed_once(self):
        self.publish(PAYLOAD, FP)
        self.stop()
        self.start()
        self.assertTrue(self.has())
        self.assertTrue(self.has())
        self.assertEqual(self.state.blobs.hashed, 1)


class UpgradeTest(unittest.TestCase):
    """A store from a server that did not record the last use."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.clock = FakeClock()
        store = FileStore(self.root / "store")
        source = self.root / "input"
        source.write_bytes(PAYLOAD)
        entry = layer(Key(*KEY), 1, FULL, blob=source)
        store.put_blob(entry, source)
        store.put_manifest(entry)
        store.mark_used(entry, self.clock() - 90 * DAY)
        self.store = store

    def tearDown(self):
        self._tmp.cleanup()

    def serve_and_sweep(self) -> list[int]:
        state = cache_server.State(self.store.root, self.root / "sqlite.db", clock=self.clock)
        cache_server.make_server(state).server_close()
        state.sweep(cache_server.SweepRequest.from_mapping({"dry_run": False}))
        return [m.seq for m in self.store.entries(Key(*KEY))]

    def test_an_old_entry_counts_from_the_first_start_not_from_its_publication(self):
        self.assertEqual(self.serve_and_sweep(), [1])
        self.clock.advance(7 * DAY - HOUR)
        # A restart must not start the count again.
        self.assertEqual(self.serve_and_sweep(), [1])
        self.clock.advance(HOUR + 1)
        self.assertEqual(self.serve_and_sweep(), [])


class PruneTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = FileStore(self.root / "store")
        for seq in (1, 2):
            source = self.root / f"input-{seq}"
            source.write_bytes(PAYLOAD + b"%d" % seq)
            entry = layer(Key(*KEY), seq, FULL, blob=source)
            self.store.put_blob(entry, source)
            self.store.put_manifest(entry)

    def tearDown(self):
        self._tmp.cleanup()

    def prune(self, *args: str, code: int = 0) -> str:
        repo, family, platform = KEY
        key = ["--repo", repo, "--family", family, "--platform", platform]
        done = subprocess.run(
            [sys.executable, str(ROOT / "cachectl.py"), "prune", "--keep", "1"]
            + ["--store", f"dir={self.store.root}", *(args or key)],
            env=child_env({EnvKey.PYTHONPATH: str(ROOT)}),
            capture_output=True,
            encoding="utf-8",
            timeout=60,
            check=False,
        )
        self.assertEqual(done.returncode, code, done.stderr)
        return done.stdout + done.stderr

    def seqs(self) -> list[int]:
        return [m.seq for m in self.store.entries(Key(*KEY))]

    def test_prune_deletes_only_with_apply(self):
        for args in ((), ("--all",), ("--all", "--dry-run")):
            self.assertIn('"dry_run": true', self.prune(*args))
            self.assertEqual(self.seqs(), [1, 2])
        self.prune("--all", "--apply")
        self.assertEqual(self.seqs(), [2])

    def test_prune_refuses_to_delete_while_a_server_uses_the_store(self):
        state = cache_server.State(self.store.root, self.root / "sqlite.db")
        server = cache_server.make_server(state)
        try:
            self.assertIn("in use", self.prune("--all", "--apply", code=2))
            self.assertEqual(self.seqs(), [1, 2])
            self.prune("--all")
        finally:
            server.server_close()
        self.prune("--all", "--apply")
        self.assertEqual(self.seqs(), [2])

    def test_a_server_does_not_start_during_a_prune(self):
        state = cache_server.State(self.store.root, self.root / "sqlite.db")
        with hold_store(self.store.root, exclusive=True), self.assertRaises(StoreInUse):
            cache_server.make_server(state)
        cache_server.make_server(state).server_close()


class LogSyncTest(LocalServerTest):
    """Each disk sync can take a second on a busy disk, and requests time out at 10."""

    def test_requests_do_not_sync_the_log(self):
        with SessionLog(self.state.db_path) as log:
            self.assertEqual(log.sync_level(), 1, "NORMAL: no sync per commit")
        wal = self.state.db_path.with_name(self.state.db_path.name + "-wal")
        self.open()
        # The last connection to close would checkpoint, which syncs, and remove it.
        self.assertTrue(wal.exists(), "a request closed the last connection")


if __name__ == "__main__":
    unittest.main()
