import hashlib
import tempfile
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from cachelib.mirror import Mirror
from cachelib.object_store import ObjectInfo


class Bucket:
    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.reads: Counter[str] = Counter()
        self.fail = False
        self.bad_once = False

    def get(self, key: str, limit: int) -> bytes:
        self.reads[key] += 1
        if key not in self.objects:
            raise FileNotFoundError(key)
        if self.bad_once and key.startswith("chunks/"):
            self.bad_once = False
            return b"bad"
        return self.objects[key]

    def has(self, key: str) -> bool:
        return key in self.objects

    def put(self, key: str, data: bytes) -> None:
        if self.fail and key.startswith("chunks/"):
            raise OSError("offline")
        self.objects[key] = data

    def keys(self):
        for key in list(self.objects):
            yield ObjectInfo(key, 0.0)

    def delete(self, key: str) -> None:
        del self.objects[key]


class MirrorTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.bucket = Bucket()
        self.src = self.root / "source"
        self.src.write_bytes(b"abcdwxyzabcd!")
        self.digest = "sha256:" + hashlib.sha256(self.src.read_bytes()).hexdigest()
        self.dst = self.root / "dst"
        self.m = Mirror(self.bucket, self.root / "cas", b"s" * 32, chunk_size=4)

    def test_race_reuse_and_retry(self):
        with ThreadPoolExecutor(3) as pool:
            list(pool.map(lambda _: self.m.publish(self.src, self.digest), range(3)))
        self.assertEqual(len(self.bucket.objects), 4)
        self.bucket.bad_once = True
        self.m.restore(self.dst, self.digest)
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())
        reads = sum(self.bucket.reads.values())
        self.assertEqual(reads, 5)
        self.m.restore(self.dst, self.digest)
        self.assertEqual(sum(self.bucket.reads.values()), reads + 1)

    def test_failure_is_atomic(self):
        self.bucket.fail = True
        with self.assertRaises(OSError):
            self.m.publish(self.src, self.digest)
        self.assertFalse(self.bucket.objects)
        self.bucket.fail = False
        self.m.publish(self.src, self.digest)
        self.dst.write_bytes(b"old")
        manifest = next(k for k in self.bucket.objects if k.startswith("manifests/"))
        self.bucket.objects[manifest] += b"x"
        with self.assertRaises(OSError):
            self.m.restore(self.dst, self.digest)
        self.assertEqual(self.dst.read_bytes(), b"old")

    def test_resume_and_gc(self):
        self.m.publish(self.src, self.digest)
        k = next(k for k in self.bucket.objects if k.startswith("chunks/"))
        data = self.bucket.objects.pop(k)
        with self.assertRaises(OSError):
            self.m.restore(self.dst, self.digest)
        self.assertFalse(self.dst.exists())
        self.bucket.objects[k] = data
        self.m.restore(self.dst, self.digest)
        self.bucket.objects["chunks/" + "0" * 64] = b"orphan"
        self.m.sweep({self.digest}, before=1, apply=False)
        self.assertEqual(len(self.bucket.objects), 5)
        self.m.sweep({self.digest}, before=1, apply=True)
        self.assertEqual(len(self.bucket.objects), 4)

    def test_shared_chunks_survive_sweep(self):
        self.m.publish(self.src, self.digest)
        self.src.write_bytes(b"abcdabcd")
        newer = "sha256:" + hashlib.sha256(self.src.read_bytes()).hexdigest()
        self.m.publish(self.src, newer)
        self.assertEqual(len(self.bucket.objects), 5)
        self.m.sweep({newer}, before=1, apply=True)
        self.assertEqual(len(self.bucket.objects), 2)
        self.m.restore(self.dst, newer)
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())

    def test_wrong_signing_key_and_swapped_object(self):
        self.m.publish(self.src, self.digest)
        other = Mirror(self.bucket, self.root / "other", b"a" * 32)
        with self.assertRaises(OSError):
            other.restore(self.dst, self.digest)
        self.assertEqual(sum(self.bucket.reads.values()), 1)
        self.bucket.objects["manifests/" + "0" * 64] = self.bucket.objects[
            "manifests/" + self.digest[7:]
        ]
        with self.assertRaises(OSError):
            self.m.restore(self.dst, "sha256:" + "0" * 64)
        self.assertFalse(self.dst.exists())

    def test_bad_source_does_not_publish(self):
        with self.assertRaises(OSError):
            self.m.publish(self.src, "sha256:" + "0" * 64)
        self.assertFalse(any(k.startswith("manifests/") for k in self.bucket.objects))

    def test_config_is_private(self):
        from unittest.mock import patch

        from cachelib.mirror import open_mirror

        path = self.root / "test.toml"
        path.write_text(
            f'endpoint="https://example.org"\nbucket="bucket"\nprefix="test"\nroot="{self.root}"\nsecret="{"aa" * 32}"\nuploads=2\n'
        )
        path.chmod(0o644)
        with self.assertRaises(PermissionError):
            open_mirror(path)
        path.chmod(0o600)
        with patch("cachelib.mirror.S3Store", return_value=self.bucket):
            self.assertEqual(open_mirror(path).up.limit, 2)
