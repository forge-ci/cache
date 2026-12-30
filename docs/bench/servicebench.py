import hashlib
import http.client
import json
import multiprocessing
import resource
import statistics
import sys
import tempfile
import time
from pathlib import Path

from tests.test_server import KEY


def serve(ctrl, root):
    import cache_server as s

    server = s.make_server(s.State(root / "store", root / "db"))
    import threading

    threading.Thread(target=server.serve_forever, daemon=True).start()
    ctrl.send(server.server_address[1])
    while ctrl.recv():
        ctrl.send((time.process_time(), resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
    server.shutdown()
    server.server_close()


def trial():
    path = Path(sys.argv[1])
    n = path.stat().st_size
    with path.open("rb") as fp:
        digest = "sha256:" + hashlib.file_digest(fp, "sha256").hexdigest()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        parent, child = multiprocessing.Pipe()
        p = multiprocessing.Process(target=serve, args=(child, root))
        p.start()
        port = parent.recv()
        client = http.client.HTTPConnection("127.0.0.1", port, timeout=15)

        def stats():
            parent.send(1)
            return parent.recv()

        def session():
            client.request("POST", "/sessions", json.dumps(KEY))
            response = client.getresponse()
            return json.loads(response.read())["id"]

        try:
            rows = []
            for i in range(5):
                session_id = session()
                before, _ = stats()
                start = time.perf_counter()
                with path.open("rb") as fp:
                    client.request(
                        "POST",
                        "/sessions/" + session_id + "/publish",
                        fp,
                        {"Content-Length": str(n)},
                    )
                    res = client.getresponse()
                    assert json.loads(res.read())["digest"] == digest
                t1 = time.perf_counter() - start
                after, mem = stats()
                start = time.perf_counter()
                client.request("GET", "/blobs/" + digest)
                res = client.getresponse()
                assert res.status == 200
                h = hashlib.sha256()
                while block := res.read(1 << 20):
                    h.update(block)
                assert digest == "sha256:" + h.hexdigest()
                t2 = time.perf_counter() - start
                end, mem = stats()
                rows.append([t1, t2, after - before, end - after])
                (root / "store" / "blobs" / "sha256" / digest[7:]).unlink()
            print(
                n,
                mem,
                [
                    (round(statistics.median(col) * 1000, 2), round(sorted(col)[4] * 1000, 2))
                    for col in zip(*rows)
                ],
                flush=True,
            )
        finally:
            client.close()
            parent.send(0)
            p.join()


if __name__ == "__main__":
    trial()
