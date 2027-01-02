"""Upload once, reuse while in use, upload again only when the dependencies change."""

from __future__ import annotations

import concurrent.futures
import io
import json
import secrets
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import cache_server
from cachelib.access import Access, AccessPolicy, Credential, Grant, Scope, token_digest
from cachelib.client import CacheClient, CacheError
from cachelib.fingerprint import DependencyInputs, Fingerprint, Setting
from cachelib.manifest import Key
from cachelib.retention import DEFAULT_MAX_IDLE_S, sweep_all
from cachelib.store import FileStore
from tests.test_store import FULL, layer

KEY = ("forge-ci/soldr", "release", "linux-x64")
IDENTITY = "rustc1.100.0-linux-x64-release"
PAYLOAD = b"compiled-dependencies" * 40
HOUR = 3600
DAY = 24 * HOUR


class FakeClock:
    def __init__(self) -> None:
        self.seconds = 1_800_000_000

    def __call__(self) -> float:
        return self.seconds

    def advance(self, seconds: int) -> None:
        self.seconds += seconds


def inputs(dependencies: bytes = b"serde 1.0.0", toolchain: str = "1.100.0") -> DependencyInputs:
    return DependencyInputs(
        dependencies=dependencies,
        toolchain=toolchain,
        target="x86_64-unknown-linux-gnu",
        settings=(Setting("profile", "release"), Setting("features", "default")),
    )


FP = Fingerprint.of(inputs())
CHANGED = Fingerprint.of(inputs(dependencies=b"serde 1.0.1"))


class ReuseServerTest(unittest.TestCase):
    """A server with a clock the test moves and one token per role."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.clock = FakeClock()
        scope = (Scope.parse(KEY[0], KEY[1]),)
        other = (Scope.parse("forge-ci/other", "*"),)
        tokens = [secrets.token_hex(32) for _ in range(4)]
        grants = (
            Grant("publisher", Access.PUBLISH, scope),
            Grant("reader", Access.READ, scope),
            Grant("other", Access.PUBLISH, other),
            Grant("admin", Access.ADMIN),
        )
        policy = AccessPolicy(
            tuple(
                Credential(token_digest(token), grant)
                for token, grant in zip(tokens, grants, strict=True)
            )
        )
        self.state = cache_server.State(
            self.root / "store", self.root / "sqlite.db", policy=policy, clock=self.clock
        )
        self.server = cache_server.make_server(self.state)
        self.base = "http://127.0.0.1:%d" % self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.publisher, self.reader, self.other, self.admin = (
            CacheClient(self.base, token=token) for token in tokens
        )
        self.admin_token = tokens[3]

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        self._tmp.cleanup()

    def open(self, client: CacheClient, identity: str = IDENTITY) -> str:
        return client.open(*KEY, identity)

    def publish(self, data: bytes = PAYLOAD, fingerprint: Fingerprint | None = FP) -> None:
        session = self.open(self.publisher)
        self.publisher.publish(session, data, fingerprint)
        self.publisher.close(session)

    def restore(self, client: CacheClient) -> bool:
        session = self.open(client)
        hit = client.restore(session).hit
        client.close(session)
        return hit

    def sweep(self, **fields: object) -> None:
        body = json.dumps({"dry_run": False, **fields}).encode()
        request = urllib.request.Request(self.base + "/sweep", data=body, method="POST")
        request.add_header("Authorization", f"Bearer {self.admin_token}")
        with urllib.request.urlopen(request, timeout=10) as response:
            self.assertEqual(response.status, 200)

    def stored(self) -> list[int]:
        return [m.seq for m in self.state.store().entries(Key(*KEY))]

    def blobs(self) -> int:
        root = self.state.store_root / "blobs" / "sha256"
        return sum(1 for path in root.iterdir() if path.is_file())


class IdleAgeTest(ReuseServerTest):
    def test_kept_at_6_days_23_hours_and_removed_after_7_days(self):
        self.assertEqual(DEFAULT_MAX_IDLE_S, 7 * DAY)
        self.publish()
        self.clock.advance(6 * DAY + 23 * HOUR)
        self.sweep()
        self.assertEqual(self.stored(), [1])
        self.clock.advance(HOUR)
        self.sweep()
        self.assertEqual(self.stored(), [1], "exactly 7 days is not past the limit")
        self.clock.advance(1)
        self.sweep()
        self.assertEqual(self.stored(), [], "the newest entry expires too")
        self.assertEqual(self.blobs(), 0)

    def test_a_restore_extends_it(self):
        self.publish()
        self.clock.advance(6 * DAY)
        self.assertTrue(self.restore(self.reader))
        self.clock.advance(6 * DAY)
        self.sweep()
        self.assertEqual(self.stored(), [1])
        self.clock.advance(DAY + 1)
        self.sweep()
        self.assertEqual(self.stored(), [])

    def test_a_refused_or_failed_request_does_not(self):
        session = self.open(self.publisher)
        self.publisher.publish(session, PAYLOAD, FP)
        self.clock.advance(6 * DAY)
        anonymous = CacheClient(self.base)
        for client, status in ((anonymous, 401), (self.other, 403), (self.reader, 403)):
            with self.assertRaises(CacheError) as caught:
                client.restore(session)
            self.assertEqual(caught.exception.status, status)
        # A miss under another identity does not count either.
        unrelated = self.open(self.reader, "another-identity")
        self.assertFalse(self.reader.restore(unrelated).hit)
        self.clock.advance(DAY + 1)
        self.sweep()
        self.assertEqual(self.stored(), [])

    def test_a_restore_without_the_bytes_does_not(self):
        self.publish()
        for path in (self.state.store_root / "blobs" / "sha256").iterdir():
            path.unlink()
        self.clock.advance(6 * DAY)
        self.restore(self.reader)
        self.clock.advance(DAY + 1)
        self.sweep()
        self.assertEqual(self.stored(), [])

    def test_the_limit_is_configurable_and_the_sweep_stays_dry_by_default(self):
        self.publish()
        self.clock.advance(30 * DAY)
        self.sweep(max_idle_s=None)
        self.assertEqual(self.stored(), [1])
        self.sweep(max_idle_s=31 * DAY)
        self.assertEqual(self.stored(), [1])
        self.sweep(dry_run=True)
        self.assertEqual(self.stored(), [1])
        for bad in (0, -1, "7", True):
            with self.assertRaises(urllib.error.HTTPError) as caught:
                self.sweep(max_idle_s=bad)
            self.assertEqual(caught.exception.code, 400)
            caught.exception.close()
        self.assertEqual(self.stored(), [1])

    def test_a_chain_goes_or_stays_as_a_whole(self):
        for index in range(3):
            self.publish(PAYLOAD + b"%d" % index, None)
            self.clock.advance(3 * DAY)
        # The base is 9 days old, the newest delta 3: the chain is in use.
        self.sweep()
        self.assertEqual(self.stored(), [1, 2, 3])
        self.clock.advance(4 * DAY + 1)
        self.sweep()
        self.assertEqual(self.stored(), [])


class RunningRestoreTest(ReuseServerTest):
    def test_a_restore_running_during_the_sweep_survives(self):
        self.publish(b"old" * 30, None)
        running = self.open(self.reader)
        layers = self.reader.restore(running).layers
        for index in range(6):
            self.publish(b"new-%d" % index * 30, None)
        self.sweep(keep=1, max_bytes=1)
        self.clock.advance(2 * HOUR)
        self.sweep(keep=1, max_idle_s=HOUR)
        self.reader.download(layers[0], self.root / "layer")
        self.assertEqual((self.root / "layer").read_bytes(), b"old" * 30)
        self.reader.close(running)
        self.sweep(keep=1, max_idle_s=HOUR)
        self.assertNotIn(1, self.stored())

    def test_a_session_that_was_never_closed_does_not_pin_forever(self):
        self.publish()
        self.reader.restore(self.open(self.reader))
        self.clock.advance(7 * DAY + 1)
        self.sweep()
        self.assertEqual(self.stored(), [])

    def test_a_sweep_waits_for_the_restore_decision(self):
        # Plan, last use and log entry happen under the lock the sweep needs.
        self.publish()
        with self.state.index_lock, concurrent.futures.ThreadPoolExecutor(1) as pool:
            pending = pool.submit(self.restore, self.reader)
            with self.assertRaises(concurrent.futures.TimeoutError):
                pending.result(timeout=0.2)
            self.state.index_lock.release()
            try:
                self.assertTrue(pending.result(timeout=10))
            finally:
                self.state.index_lock.acquire()

    def test_an_upload_of_bytes_that_a_sweep_removes_keeps_its_blob(self):
        store = FileStore(self.root / "plain")
        source = self.root / "input"
        source.write_bytes(PAYLOAD)
        entry = layer(Key(*KEY), 1, FULL, blob=source)
        store.put_blob(entry, source)
        store.put_manifest(entry)
        store.track_use(0)
        store.mark_used(entry, 0)
        with store.staged_blob(io.BytesIO(PAYLOAD), len(PAYLOAD)) as staged:
            sweep_all(store, dry_run=False, clock=self.clock)
            self.assertFalse(store.blob_path(entry.digest).exists())
            store.commit_blob(staged)
        self.assertEqual(store.blob_path(entry.digest).read_bytes(), PAYLOAD)


class FingerprintTest(unittest.TestCase):
    def test_every_input_changes_it_and_the_order_of_settings_does_not(self):
        base = inputs()
        variants = [
            inputs(dependencies=b"other"),
            inputs(toolchain="1.101.0"),
            DependencyInputs(
                base.dependencies, base.toolchain, "aarch64-apple-darwin", base.settings
            ),
            DependencyInputs(base.dependencies, base.toolchain, base.target, base.settings[:1]),
        ]
        digests = {Fingerprint.of(value).digest for value in (base, *variants)}
        self.assertEqual(len(digests), len(variants) + 1)
        reordered = DependencyInputs(
            base.dependencies, base.toolchain, base.target, tuple(reversed(base.settings))
        )
        self.assertEqual(Fingerprint.of(reordered), FP)

    def test_incomplete_inputs_and_malformed_digests_are_refused(self):
        with self.assertRaises(ValueError):
            inputs(dependencies=b"")
        with self.assertRaises(ValueError):
            inputs(toolchain=" ")
        with self.assertRaises(ValueError):
            DependencyInputs(b"x", "1", "t", (Setting("a", "1"), Setting("a", "2")))
        for bad in ("", "abc", "sha256:" + "A" * 64, FP.digest + "0"):
            with self.assertRaises(ValueError):
                Fingerprint(bad)


class SkipUploadTest(ReuseServerTest):
    def ensure(self, fingerprint: Fingerprint, data: bytes = PAYLOAD) -> bool:
        """One release run: pack and upload only if needed. True when it uploaded."""
        packed: list[bytes] = []

        def pack() -> bytes:
            packed.append(data)
            return data

        session = self.open(self.publisher)
        result = self.publisher.publish_if_needed(session, fingerprint, pack)
        self.publisher.close(session)
        self.assertEqual(result is not None, bool(packed))
        return bool(packed)

    def test_an_unchanged_fingerprint_skips_and_a_changed_one_uploads(self):
        self.assertTrue(self.ensure(FP))
        self.assertFalse(self.ensure(FP))
        self.assertEqual(self.stored(), [1])
        self.assertTrue(self.ensure(CHANGED, PAYLOAD + b"2"))
        self.assertEqual(self.stored(), [1, 2])
        # Back to the first one: a restore would now give the second.
        self.assertTrue(self.ensure(FP))
        self.assertFalse(self.ensure(FP))
        self.assertTrue(self.restore(self.reader))

    def test_a_skipped_upload_counts_as_use(self):
        self.ensure(FP)
        self.clock.advance(6 * DAY)
        self.assertFalse(self.ensure(FP))
        self.clock.advance(6 * DAY)
        self.sweep()
        self.assertEqual(self.stored(), [1])

    def test_any_doubt_is_a_no(self):
        session = self.open(self.publisher)
        self.assertFalse(self.publisher.has(session, FP), "nothing published")
        self.publisher.publish(session, PAYLOAD)
        self.assertFalse(self.publisher.has(session, FP), "published without a fingerprint")
        self.publisher.publish(session, PAYLOAD + b"2", FP)
        self.assertTrue(self.publisher.has(session, FP))
        foreign = self.open(self.publisher, "another-identity")
        self.assertFalse(self.publisher.has(foreign, FP), "another identity")

        blob = next(p for p in (self.state.store_root / "blobs" / "sha256").iterdir())
        saved = blob.read_bytes()
        blob.write_bytes(saved[:-1])
        self.assertFalse(self.publisher.has(session, FP), "a layer has the wrong size")
        blob.unlink()
        self.assertFalse(self.publisher.has(session, FP), "a layer is gone")

    def test_the_client_takes_every_failure_for_a_no(self):
        session = self.open(self.publisher)
        self.publisher.publish(session, PAYLOAD, FP)
        self.assertFalse(CacheClient(self.base).has(session, FP))
        self.assertFalse(self.publisher.has("0" * 32, FP))
        self.publisher.close(session)
        self.assertFalse(self.publisher.has(session, FP))
        closed = CacheClient("http://127.0.0.1:1", timeout=1)
        self.assertFalse(closed.has(session, FP))

    def test_asking_needs_read_access_and_stays_in_scope(self):
        self.ensure(FP)
        session = self.open(self.reader)
        self.assertTrue(self.reader.has(session, FP))
        body = json.dumps({"fingerprint": FP.digest}).encode()
        path = f"{self.base}/sessions/{session}/present"
        for token, status in ((None, 401), (self.other.token, 403)):
            request = urllib.request.Request(path, data=body, method="POST")
            if token is not None:
                request.add_header("Authorization", f"Bearer {token}")
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(request, timeout=10)
            self.assertEqual(caught.exception.code, status)
            self.assertNotIn(b"true", caught.exception.read())
            caught.exception.close()

    def test_publishing_one_fingerprint_at_the_same_time_is_harmless(self):
        sessions = [self.open(self.publisher) for _ in range(8)]
        for same_bytes in (True, False):
            fingerprint = FP if same_bytes else CHANGED

            def publish(index: int) -> int:
                data = PAYLOAD if same_bytes else PAYLOAD + b"%d" % index
                return self.publisher.publish(sessions[index], data, fingerprint).seq

            with concurrent.futures.ThreadPoolExecutor(8) as pool:
                seqs = set(pool.map(publish, range(8)))
            self.assertEqual(len(seqs), 1, "every publisher gets the one entry")
            self.assertTrue(self.restore(self.reader))
        self.assertEqual(self.stored(), [1, 2])
        self.assertEqual(self.blobs(), 2)

    def test_the_same_bytes_again_never_break_the_chain(self):
        # A delta whose digest is already in its own chain cannot be walked.
        first, second = PAYLOAD, PAYLOAD + b"2"
        for data in (first, first, second, first, second):
            self.publish(data, None)
            self.assertTrue(self.restore(self.reader))

    def test_a_malformed_fingerprint_stores_nothing(self):
        session = self.open(self.publisher)
        request = urllib.request.Request(
            f"{self.base}/sessions/{session}/publish", data=PAYLOAD, method="POST"
        )
        request.add_header("Authorization", f"Bearer {self.publisher.token}")
        request.add_header("X-Cache-Fingerprint", "latest")
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=10)
        self.assertEqual(caught.exception.code, 400)
        caught.exception.close()
        self.assertEqual(self.stored(), [])


if __name__ == "__main__":
    unittest.main()
