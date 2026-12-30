"""Run from the cache checkout with PYTHONPATH=. python mirror_bench.py FILE.

The fake object store keeps the payload in process memory. Its 20 ms latency
is modeled per call and no bandwidth constraint is applied. Linux RSS includes
the fake origin. Pass one file per invocation to isolate process peaks.
"""

import hashlib
import json
import resource
import statistics
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from cachelib.mirror import Mirror
from tests.test_mirror import Bucket


class DelayedBucket(Bucket):
    def has(self, key: str) -> bool:
        time.sleep(0.020)
        return super().has(key)

    def get(self, key: str, limit: int) -> bytes:
        time.sleep(0.020)
        return super().get(key, limit)

    def put(self, key: str, data: bytes) -> None:
        time.sleep(0.020)
        super().put(key, data)


def measure(src, digest, chunk, up, down):
    samples = []
    for _ in range(5):
        bucket = DelayedBucket()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            mirror = Mirror(
                bucket,
                root / "cas",
                b"x" * 32,
                chunk_size=chunk,
                uploads=up,
                downloads=down,
            )
            sample = {}
            for stage in ("publish", "cold", "warm"):
                cpu = time.process_time()
                start = time.perf_counter()
                if stage == "publish":
                    mirror.publish(src, digest)
                else:
                    mirror.restore(root / "out", digest)
                sample[stage] = (time.perf_counter() - start) * 1000
                sample[stage + "_cpu"] = (time.process_time() - cpu) * 1000
                if stage == "cold":
                    requests = sum(bucket.reads.values())
                elif stage == "warm" and sum(bucket.reads.values()) != requests + 1:
                    raise RuntimeError("unexpected warm chunk read")
            samples.append(sample)
    report = {
        k: [round(f(row[k] for row in samples), 1) for f in (statistics.median, max)]
        for k in samples[0]
    }
    return dict(
        size=src.stat().st_size,
        chunk=chunk,
        upload=up,
        download=down,
        cold_gets=requests,
        peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        p50_p95_ms=report,
    )


if __name__ == "__main__":
    source = Path(sys.argv[1])
    with source.open("rb") as stream:
        identity = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
    for settings in [
        (4194304, 1, 1),
        (4194304, 8, 16),
        (96000000, 8, 16),
        (96000000, 1, 1),
        (256000000, 8, 16),
    ]:
        with ProcessPoolExecutor(max_workers=1) as worker:
            result = worker.submit(measure, source, identity, *settings).result()
            print(json.dumps(result), flush=True)
