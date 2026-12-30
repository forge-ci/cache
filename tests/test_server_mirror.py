"""Service contract for the optional chunk mirror, without a provider account."""

from __future__ import annotations

import concurrent.futures
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cachelib.store import FileStore
from tests.test_server import PAYLOAD, ServerTest
from tests.test_store import FULL, KEY, layer


class RecordingMirror:
    def __init__(self) -> None:
        self.published: dict[str, bytes] = {}
        self.reads = 0
        self.offline = False

    def publish(self, source: Path, digest: str) -> None:
        if self.offline:
            raise OSError("offline")
        self.published[digest] = source.read_bytes()

    def restore(self, destination: Path, digest: str) -> None:
        self.reads += 1
        if self.offline or digest not in self.published:
            raise OSError("unavailable")
        temp = destination.with_suffix(".part")
        temp.write_bytes(self.published[digest])
        temp.replace(destination)


class MirrorServerTest(ServerTest):
    def test_local_first_and_one_repair_for_concurrent_readers(self):
        mirror = RecordingMirror()
        self.state.mirror = mirror
        data = PAYLOAD * 1200
        status, result = self.publish(self.session["id"], data)
        self.assertEqual(status, 201)
        digest = result["digest"]
        self.assertEqual(mirror.published[digest], data)
        url = f"/blobs/{digest}"
        self.assertEqual(self.call("GET", url), (200, data))
        self.assertEqual(mirror.reads, 0)
        (self.state.store_root / "blobs" / "sha256" / digest[7:]).unlink()
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            reads = [pool.submit(self.call, "GET", url) for _ in range(4)]
            for read in reads:
                self.assertEqual(read.result(), (200, data))
        self.assertEqual(mirror.reads, 1)

    def test_outage_preserves_local_publish_and_missing_digest_is_404(self):
        mirror = RecordingMirror()
        self.state.mirror = mirror
        mirror.offline = True
        status, result = self.publish(self.session["id"])
        self.assertEqual(status, 201)
        self.assertEqual(self.call("GET", f"/blobs/{result['digest']}"), (200, PAYLOAD))
        self.assertEqual(self.call("GET", "/blobs/sha256:" + "0" * 64)[0], 404)
        self.assertEqual(mirror.reads, 1)

    def test_transfer_does_not_load_whole_blob(self):
        with (
            patch("cache_server.Handler._body", side_effect=AssertionError),
            patch.object(Path, "read_bytes", side_effect=AssertionError),
        ):
            status, result = self.publish(self.session["id"])
            self.assertEqual(status, 201)
            self.assertEqual(self.call("GET", f"/blobs/{result['digest']}"), (200, PAYLOAD))


class BlobCommitTest(unittest.TestCase):
    def test_short_read_leaves_no_blob(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = FileStore(tmp)
            with self.assertRaises(ValueError):
                store.receive_blob(io.BytesIO(b"short"), 100)
            self.assertFalse(any(path.is_file() for path in Path(tmp).rglob("*")))

    def test_contending_writers_never_reuse_staging(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input"
            source.write_bytes(PAYLOAD)
            store = FileStore(root)
            entry = layer(KEY, 1, FULL, blob=source)

            def write() -> None:
                store.put_blob(entry, source)
                store.put_manifest(entry)

            with concurrent.futures.ThreadPoolExecutor(8) as pool:
                writes = [pool.submit(write) for _ in range(32)]
                for task in writes:
                    task.result()
            self.assertEqual(store.entries(KEY), [entry])
            self.assertEqual(store.get_blob(entry, root / "out").read_bytes(), PAYLOAD)
