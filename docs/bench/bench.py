"""Linux local CAS microbenchmark. No HTTP or production credentials.

Usage: python bench.py PREVIOUS CURRENT [--runs 10]
Each trial copies and hashes slices into a memory-backed file, then
restores to cold and warm local outputs. Cold includes populating local CAS.
Warm reassembles from verified chunks and reads zero bytes from origin.
Linux page cache may be warm throughout. No assumed network delay.
"""

import argparse
import hashlib
import json
import math
import os
import resource
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack


def transfer(src, outputs, offset, length):
    digest = hashlib.sha256()
    end = offset + length
    while offset < end:
        block = os.pread(src, min(end - offset, 512 * 1024), offset)
        if not block:
            raise EOFError
        digest.update(block)
        for fd in outputs:
            if os.pwrite(fd, block, offset) != len(block):
                raise OSError("short write")
        offset += len(block)
    return digest.hexdigest()


def ranges(size, stride):
    return [(o, min(stride, size - o)) for o in range(0, size, stride)]


def trial(fd, parts, up, down, clients):
    with ExitStack() as stack:

        def new():
            f = os.memfd_create("local-cas")
            stack.callback(os.close, f)
            return f

        origin = new()
        sinks = [(new(), new()) for _ in range(clients)]
        stats = {}

        def stage(name, jobs, workers):
            cpu = time.process_time()
            start = time.perf_counter()
            with ThreadPoolExecutor(max_workers=workers) as pool:
                results = [pool.submit(transfer, *job) for job in jobs]
                hashes = [future.result() for future in results]
            stats[name] = (time.perf_counter() - start) * 1000
            stats[name + "_cpu"] = (time.process_time() - cpu) * 1000
            return hashes

        manifest = stage("upload", ((fd, [origin], *p) for p in parts), up)
        cold = stage("cold", ((origin, pair, *p) for pair in sinks for p in parts), down)
        warm = stage("warm", ((cache, [out], *p) for cache, out in sinks for p in parts), down)
        if cold != manifest * clients or warm != cold:
            raise ValueError("digest mismatch")
        return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous")
    parser.add_argument("current")
    parser.add_argument("--runs", type=int, default=10)
    args = parser.parse_args()
    with open(args.previous, "rb") as prev, open(args.current, "rb") as cur:
        size = os.fstat(cur.fileno()).st_size
        old = os.fstat(prev.fileno()).st_size
        for stride in (0, 4194304, 96000000, 256000000):
            parts = ranges(size, stride or size)
            prior = {transfer(prev.fileno(), (), *p) for p in ranges(old, stride or old)}
            reused = sum(p[1] for p in parts if transfer(cur.fileno(), (), *p) in prior)
            for up, down, clients in [(1, 1, 1), (8, 16, 1), (8, 16, 2)]:
                if len(parts) == 1 and clients == 1 and up == 8:
                    continue
                samples = [trial(cur.fileno(), parts, up, down, clients) for _ in range(args.runs)]
                summary = {}
                for key in samples[0]:
                    data = sorted(s[key] for s in samples)
                    summary[key] = [
                        round(statistics.median(data), 2),
                        round(data[math.ceil(0.95 * len(data)) - 1], 2),
                    ]
                print(
                    json.dumps(
                        dict(
                            size=size,
                            stride=stride,
                            chunks=len(parts),
                            reuse=reused,
                            up=up,
                            down=down,
                            clients=clients,
                            runs=args.runs,
                            p50_p95_ms=summary,
                            process_peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                        )
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
