"""Two simultaneous cold readers of one OBS artifact, sharing a chunk cache."""

import hashlib
import json
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from mirror_bench import DelayedBucket, Mirror

source = Path(sys.argv[1])
with source.open("rb") as f:
    digest = "sha256:" + hashlib.file_digest(f, "sha256").hexdigest()
for _ in range(5):
    with tempfile.TemporaryDirectory() as d, ThreadPoolExecutor(2) as pool:
        bucket = DelayedBucket()
        root = Path(d)
        m = Mirror(bucket, root / "cas", b"x" * 32, chunk_size=4194304, uploads=8, downloads=16)
        m.publish(source, digest)
        cpu = time.process_time()
        start = time.perf_counter()
        results = [pool.submit(m.restore, root / name, digest) for name in ["A", "B"]]
        for r in results:
            r.result()
        print(
            json.dumps(
                dict(
                    ms=1000 * (time.perf_counter() - start),
                    cpu_ms=1000 * (time.process_time() - cpu),
                    gets=sum(bucket.reads.values()),
                )
            ),
            flush=True,
        )
