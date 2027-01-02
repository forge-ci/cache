"""Who may do what: the access policy, and every route of the service held to it."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import secrets
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import cache_server
from cache_server import HttpMethod, RouteName
from cachelib._env import EnvKey, child_env
from cachelib.access import Access, PolicyError, load_policy, single_token_policy
from tests.test_server import KEY, PAYLOAD, ServerTest

ROOT = Path(__file__).resolve().parent.parent
REPO_A = "forge-ci/soldr"
REPO_B = "forge-ci/other"
SESSION = "/sessions/" + "0" * 32
DIGEST = "sha256:" + "0" * 64

# The whole HTTP surface. A new route has to be added to both tables on purpose,
# with the access level it needs and a path that reaches it.
EXPECTED_ACCESS = {
    (HttpMethod.GET, RouteName.HEALTH): Access.READ,
    (HttpMethod.POST, RouteName.SESSIONS): Access.READ,
    (HttpMethod.GET, RouteName.SESSIONS): Access.READ,
    (HttpMethod.GET, RouteName.SESSION): Access.READ,
    (HttpMethod.POST, RouteName.RESTORE): Access.READ,
    (HttpMethod.POST, RouteName.PUBLISH): Access.PUBLISH,
    (HttpMethod.POST, RouteName.PRESENT): Access.READ,
    (HttpMethod.POST, RouteName.CLOSE): Access.READ,
    (HttpMethod.POST, RouteName.REPLAY): Access.READ,
    (HttpMethod.GET, RouteName.BLOB): Access.READ,
    (HttpMethod.GET, RouteName.LAYER_BLOB): Access.ADMIN,
    (HttpMethod.POST, RouteName.SWEEP): Access.ADMIN,
}
SAMPLE_PATHS = {
    (HttpMethod.GET, RouteName.HEALTH): "/health",
    (HttpMethod.POST, RouteName.SESSIONS): "/sessions",
    (HttpMethod.GET, RouteName.SESSIONS): "/sessions",
    (HttpMethod.GET, RouteName.SESSION): SESSION,
    (HttpMethod.POST, RouteName.RESTORE): SESSION + "/restore",
    (HttpMethod.POST, RouteName.PUBLISH): SESSION + "/publish",
    (HttpMethod.POST, RouteName.PRESENT): SESSION + "/present",
    (HttpMethod.POST, RouteName.CLOSE): SESSION + "/close",
    (HttpMethod.POST, RouteName.REPLAY): SESSION + "/replay",
    (HttpMethod.GET, RouteName.BLOB): "/blobs/" + DIGEST,
    (HttpMethod.GET, RouteName.LAYER_BLOB): "/layer-blobs/" + DIGEST,
    (HttpMethod.POST, RouteName.SWEEP): "/sweep",
}


def body_for(method: HttpMethod) -> bytes | None:
    return b"{}" if method is HttpMethod.POST else None


def sha256_hex(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def grant_toml(label: str, access: str, token: str, *scopes: tuple[str, str]) -> str:
    lines = [
        "[[grant]]",
        f'label = "{label}"',
        f'access = "{access}"',
        f'token_sha256 = "{sha256_hex(token)}"',
    ]
    if scopes:
        inner = ", ".join(f'{{ repo = "{repo}", family = "{family}" }}' for repo, family in scopes)
        lines.append(f"scopes = [{inner}]")
    return "\n".join(lines) + "\n"


def write_policy(path: Path, text: str, mode: int = 0o600) -> Path:
    path.write_text(text)
    path.chmod(mode)
    return path


class PolicyServerTest(ServerTest):
    """A server with one token per role; nothing is opened in setUp."""

    def setUp(self):
        self.reader = secrets.token_hex(32)
        self.publisher = secrets.token_hex(32)
        self.other = secrets.token_hex(32)
        self.admin = secrets.token_hex(32)
        with tempfile.TemporaryDirectory() as tmp:
            policy = load_policy(
                write_policy(
                    Path(tmp) / "policy.toml",
                    grant_toml("reader", "read", self.reader, (REPO_A, "release"))
                    + grant_toml("publisher", "publish", self.publisher, (REPO_A, "release"))
                    + grant_toml("other", "publish", self.other, (REPO_B, "*"))
                    + grant_toml("admin", "admin", self.admin),
                )
            )
        self.start_server(policy)

    def request(
        self, token: str | None, method: HttpMethod, path: str, data: bytes | None = None
    ) -> tuple[int, bytes]:
        request = urllib.request.Request(self.base + path, data=data, method=method.value)
        if token is not None:
            request.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            with error:
                return error.code, error.read()

    def open_as(self, token: str, repo: str = REPO_A, family: str = "release") -> tuple[int, str]:
        body = json.dumps({**KEY, "repo": repo, "family": family}).encode()
        status, payload = self.request(token, HttpMethod.POST, "/sessions", body)
        return status, json.loads(payload).get("id", "")

    def publish_as(self, token: str, session: str, data: bytes = PAYLOAD) -> tuple[int, str]:
        path = f"/sessions/{session}/publish"
        status, payload = self.request(token, HttpMethod.POST, path, data)
        return status, json.loads(payload).get("digest", "")

    def seed(self, token: str, repo: str, data: bytes = PAYLOAD) -> tuple[str, str]:
        status, session = self.open_as(token, repo)
        self.assertEqual(status, 201)
        status, digest = self.publish_as(token, session, data)
        self.assertEqual(status, 201)
        return session, digest

    def snapshot(self) -> dict[str, bytes]:
        root = self.state.store_root
        # The store's own dot files at the top are there from the start.
        return {
            str(path.relative_to(root)): path.read_bytes()
            for path in root.rglob("*")
            if path.is_file() and path.parent != root
        }


class AuthenticationTest(PolicyServerTest):
    def test_a_missing_or_wrong_token_is_401_on_every_route(self):
        wrong = (None, "", secrets.token_hex(32), sha256_hex(self.admin), self.admin + "x")
        for (method, name), path in SAMPLE_PATHS.items():
            for token in wrong:
                with self.subTest(method=method, route=name):
                    self.assertEqual(self.request(token, method, path, body_for(method))[0], 401)

    def test_only_the_bearer_scheme_is_read(self):
        for header in (self.admin, f"Basic {self.admin}", f"Bearer{self.admin}"):
            request = urllib.request.Request(self.base + "/health")
            request.add_header("Authorization", header)
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(request, timeout=10)
            self.assertEqual(caught.exception.code, 401)
            caught.exception.close()

    def test_a_refusal_does_not_repeat_the_token(self):
        wrong = secrets.token_hex(32)
        self.assertNotIn(wrong.encode(), self.request(wrong, HttpMethod.GET, "/health")[1])
        refused = self.request(self.reader, HttpMethod.POST, "/sweep", b"{}")
        self.assertEqual(refused[0], 403)
        self.assertNotIn(self.reader.encode(), refused[1])


class RouteAccessTest(PolicyServerTest):
    def test_every_route_has_the_declared_access(self):
        served = {(route.method, route.name): route.access for route in cache_server.ROUTES}
        self.assertEqual(len(served), len(cache_server.ROUTES), "a route is declared twice")
        self.assertEqual(served, EXPECTED_ACCESS)
        self.assertEqual(SAMPLE_PATHS.keys(), EXPECTED_ACCESS.keys())

    def test_only_get_and_post_reach_the_router(self):
        # Another do_* method would be a second way in, past the route table.
        entry_points = {name for name in dir(cache_server.Handler) if name.startswith("do_")}
        self.assertEqual(entry_points, {"do_GET", "do_POST"})

    def test_every_route_refuses_each_lower_level(self):
        tokens = {Access.READ: self.reader, Access.PUBLISH: self.publisher}
        for (method, name), needed in EXPECTED_ACCESS.items():
            for access, token in tokens.items():
                with self.subTest(method=method, route=name, access=access):
                    path = SAMPLE_PATHS[method, name]
                    status, _ = self.request(token, method, path, body_for(method))
                    if access.covers(needed):
                        self.assertNotIn(status, (401, 403))
                    else:
                        self.assertEqual(status, 403)

    def test_an_unknown_route_or_method_needs_admin(self):
        for method, path, for_admin in (
            (HttpMethod.GET, "/nope", 404),
            (HttpMethod.GET, "/sweep", 405),
            (HttpMethod.POST, "/health", 405),
        ):
            for token in (self.reader, self.publisher):
                self.assertEqual(self.request(token, method, path, body_for(method))[0], 403)
            status, _ = self.request(self.admin, method, path, body_for(method))
            self.assertEqual(status, for_admin)


class PublishAccessTest(PolicyServerTest):
    def test_a_read_token_cannot_publish_and_the_store_is_unchanged(self):
        publisher_session, _ = self.seed(self.publisher, REPO_A)
        _, own_session = self.open_as(self.reader)
        before = self.snapshot()
        for session in (own_session, publisher_session):
            self.assertEqual(self.publish_as(self.reader, session, b"evil" * 50)[0], 403)
        self.assertEqual(self.snapshot(), before)

    def test_a_session_opened_by_a_reader_never_publishes(self):
        _, session = self.open_as(self.reader)
        for token in (self.publisher, self.admin):
            self.assertEqual(self.publish_as(token, session)[0], 403)
        self.assertEqual(self.snapshot(), {})

    def test_a_reader_cannot_seal_or_write_to_a_publishers_session(self):
        session, _ = self.seed(self.publisher, REPO_A)
        for operation in ("close", "restore"):
            path = f"/sessions/{session}/{operation}"
            self.assertEqual(self.request(self.reader, HttpMethod.POST, path, b"")[0], 403)
        self.assertEqual(self.publish_as(self.publisher, session, b"next" * 9)[0], 201)

    def test_an_unread_refused_body_ends_the_connection(self):
        # Kept open, the body would be parsed as the next request on it.
        address = ("127.0.0.1", self.server.server_address[1])
        connection = http.client.HTTPConnection(*address, timeout=10)
        try:
            connection.putrequest("POST", SESSION + "/publish")
            connection.putheader("Authorization", f"Bearer {self.reader}")
            connection.putheader("Content-Length", str(1 << 30))
            connection.endheaders()
            response = connection.getresponse()
            self.assertEqual(response.status, 403)
            self.assertEqual(response.headers["Connection"], "close")
        finally:
            connection.close()

    def test_sweep_is_refused_for_a_publish_token(self):
        _, session = self.open_as(self.publisher)
        for index in range(7):
            self.assertEqual(self.publish_as(self.publisher, session, b"%d" % index * 9)[0], 201)
        before = self.snapshot()
        body = json.dumps({"keep": 1, "dry_run": False}).encode()
        for token in (self.reader, self.publisher):
            self.assertEqual(self.request(token, HttpMethod.POST, "/sweep", body)[0], 403)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.request(self.admin, HttpMethod.POST, "/sweep", body)[0], 200)
        self.assertNotEqual(self.snapshot(), before)


class ScopeTest(PolicyServerTest):
    def test_a_publish_token_for_repo_a_is_refused_for_repo_b(self):
        session_b, _ = self.seed(self.other, REPO_B)
        before = self.snapshot()
        self.assertEqual(self.open_as(self.publisher, REPO_B)[0], 403)
        self.assertEqual(self.publish_as(self.publisher, session_b, b"evil" * 50)[0], 403)
        base = f"/sessions/{session_b}"
        for operation in ("/restore", "/close", "/replay"):
            status, _ = self.request(self.publisher, HttpMethod.POST, base + operation, b"")
            self.assertEqual(status, 403, operation)
        self.assertEqual(self.request(self.publisher, HttpMethod.GET, base)[0], 403)
        self.assertEqual(self.snapshot(), before)

    def test_a_family_outside_the_scope_is_refused(self):
        for family in ("pull-request", "release2", "Release"):
            self.assertEqual(self.open_as(self.publisher, family=family)[0], 403)
        self.assertEqual(self.open_as(self.other, REPO_B, "anything")[0], 201)

    def test_listing_shows_only_sessions_in_scope_and_fills_the_limit(self):
        def listed(token: str, query: str) -> set[str]:
            status, payload = self.request(token, HttpMethod.GET, "/sessions" + query)
            self.assertEqual(status, 200)
            return {session["id"] for session in json.loads(payload)["sessions"]}

        mine, _ = self.seed(self.publisher, REPO_A)
        theirs = {self.open_as(self.other, REPO_B)[1] for _ in range(3)}
        self.assertEqual(listed(self.reader, "?limit=1"), {mine})
        self.assertEqual(listed(self.reader, f"?repo={REPO_B}"), set())
        self.assertEqual(listed(self.admin, ""), {mine} | theirs)
        self.assertEqual(len(listed(self.admin, "?limit=2")), 2)

    def test_a_digest_does_not_get_around_the_scope(self):
        _, digest_a = self.seed(self.publisher, REPO_A)
        _, digest_b = self.seed(self.other, REPO_B, b"private" * 20)
        read = self.request(self.reader, HttpMethod.GET, f"/blobs/{digest_a}")
        self.assertEqual(read, (200, PAYLOAD))
        outside = self.request(self.reader, HttpMethod.GET, f"/blobs/{digest_b}")
        absent = self.request(self.reader, HttpMethod.GET, "/blobs/" + DIGEST)
        self.assertEqual((outside[0], absent[0]), (404, 404))
        # The answer must not tell that another repository holds these bytes.
        self.assertEqual(
            outside[1].replace(digest_b.encode(), b""), absent[1].replace(DIGEST.encode(), b"")
        )
        self.assertEqual(self.request(self.admin, HttpMethod.GET, f"/blobs/{digest_b}")[0], 200)

    def test_an_out_of_scope_digest_never_reaches_the_mirror(self):
        class NoMirror:
            def publish(self, source: Path, digest: str, /) -> None:
                raise AssertionError("unexpected publish")

            def restore(self, destination: Path, digest: str, /) -> None:
                raise AssertionError("unexpected restore")

        self.state.mirror = NoMirror()
        self.assertEqual(self.request(self.reader, HttpMethod.GET, "/blobs/" + DIGEST)[0], 404)


class PolicyFileTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = Path(self._tmp.name) / "policy.toml"
        self.token = secrets.token_hex(32)
        self.good = grant_toml("main", "publish", self.token, (REPO_A, "release"))

    def tearDown(self):
        self._tmp.cleanup()

    def refused(self, text: str, mode: int = 0o600) -> str:
        self.path.unlink(missing_ok=True)
        with self.assertRaises(PolicyError) as caught:
            load_policy(write_policy(self.path, text, mode))
        return str(caught.exception)

    def test_a_good_policy_loads_and_maps_the_token(self):
        for mode in (0o600, 0o640, 0o444):
            self.path.unlink(missing_ok=True)
            policy = load_policy(write_policy(self.path, self.good, mode))
            grant = policy.authenticate(f"Bearer {self.token}")
            assert grant is not None
            self.assertEqual((grant.label, grant.access), ("main", Access.PUBLISH))
            self.assertIsNone(policy.authenticate(""))

    def test_a_writable_missing_or_unreadable_file_is_refused(self):
        for mode in (0o620, 0o602, 0o666):
            self.assertIn("writable", self.refused(self.good, mode))
        for path in (self.path.with_name("absent"), self.path.parent):
            with self.assertRaises(PolicyError):
                load_policy(path)
        if os.geteuid() != 0:
            self.refused(self.good, 0o000)

    def test_a_malformed_policy_is_refused(self):
        digest = sha256_hex(self.token)
        no_scopes = grant_toml("main", "publish", self.token)
        cases = {
            "empty": "",
            "no grants": "grant = []\n",
            "not toml": "[[grant",
            "control character": self.good + "\x00",
            "unknown top-level key": "grants = 1\n" + self.good,
            "unknown grant key": self.good + 'acess = "admin"\n',
            "unknown access": self.good.replace('"publish"', '"write"'),
            "access of the wrong type": self.good.replace('"publish"', "3"),
            "short digest": self.good.replace(digest, "abc"),
            "digest that is not hex": self.good.replace(digest, "z" * 64),
            "missing label": self.good.replace('label = "main"\n', ""),
            "no scopes": no_scopes,
            "empty scopes": no_scopes + "scopes = []\n",
            "scopes on admin": self.good.replace('"publish"', '"admin"'),
            "any owner": self.good.replace(REPO_A, "*/*"),
            "no owner": self.good.replace(REPO_A, "soldr"),
            "partial repo pattern": self.good.replace(REPO_A, "forge-ci/sol*"),
            "traversal": self.good.replace(REPO_A, "forge-ci/.."),
            "a directory of the store itself": self.good.replace(REPO_A, "blobs/sha256"),
            "partial family pattern": self.good.replace('"release"', '"rel*"'),
            "scope without family": self.good.replace(', family = "release"', ""),
            "same token twice": self.good
            + grant_toml("second", "read", self.token, (REPO_A, "release")),
            "same label twice": self.good
            + grant_toml("main", "read", "another", (REPO_A, "release")),
        }
        for name, text in cases.items():
            with self.subTest(name):
                self.assertNotEqual(text, self.good, "the case changes nothing")
                self.refused(text)

    def test_an_error_does_not_repeat_what_the_file_says(self):
        # The likely mistake is a raw token pasted where its digest belongs.
        raw = "raw-" + self.token
        for text in (
            self.good.replace(sha256_hex(self.token), raw),
            self.good + f'"{raw}" = 1\n',
            f'token = "{raw}',
        ):
            self.assertNotIn(self.token, self.refused(text))


class SingleTokenTest(unittest.TestCase):
    def test_one_token_has_full_access(self):
        policy = single_token_policy("secret")
        self.assertTrue(policy.authenticated)
        grant = policy.authenticate("Bearer secret")
        assert grant is not None
        self.assertIs(grant.access, Access.ADMIN)
        for header in ("", "Bearer", "Bearer ", "Bearer other", "secret"):
            self.assertIsNone(policy.authenticate(header))

    def test_no_token_means_anonymous(self):
        anonymous = single_token_policy("  ")
        self.assertFalse(anonymous.authenticated)
        self.assertIsNotNone(anonymous.authenticate(""))


class StartupTest(unittest.TestCase):
    """The real command line, in a child process on 127.0.0.1 and a free port."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.token = secrets.token_hex(32)

    def tearDown(self):
        self._tmp.cleanup()

    def command(self, *args: str) -> list[str]:
        store = ["--store", str(self.root / "store"), "--db", str(self.root / "sqlite.db")]
        return [sys.executable, str(ROOT / "cache_server.py"), *store, "--port", "0", *args]

    def refused(self, *args: str, token: str = "") -> str:
        done = subprocess.run(
            self.command(*args),
            env=child_env({EnvKey.CACHECTL_TOKEN: token}),
            capture_output=True,
            encoding="utf-8",
            timeout=30,
            check=False,
        )
        self.assertEqual(done.returncode, 2, done.stderr)
        self.assertNotIn("listening", done.stdout)
        self.assertNotIn(self.token, done.stdout + done.stderr)
        return done.stderr

    def policy(self, text: str | None = None, mode: int = 0o600) -> str:
        good = grant_toml("reader", "read", self.token, (REPO_A, "release"))
        return str(write_policy(self.root / "policy.toml", good if text is None else text, mode))

    def test_a_bad_policy_stops_startup(self):
        self.refused("--access-policy", self.policy("[[grant"))
        self.refused("--access-policy", self.policy(""))
        self.refused("--access-policy", self.policy(mode=0o666))
        self.refused("--access-policy", str(self.root / "absent.toml"))

    def test_the_single_token_cannot_run_beside_a_policy(self):
        error = self.refused("--access-policy", self.policy(), token=self.token)
        self.assertIn("CACHECTL_TOKEN", error)

    def test_an_anonymous_server_does_not_leave_loopback(self):
        # Refused before the socket listens, so 0.0.0.0 is never served here.
        self.assertIn("loopback", self.refused("--host", "0.0.0.0"))

    def serve_and_probe(self, args: list[str], env_token: str) -> tuple[list[int], str]:
        """Status of /health and /sweep with the token, then of /health without it."""
        process = subprocess.Popen(
            self.command(*args),
            env=child_env({EnvKey.CACHECTL_TOKEN: env_token, EnvKey.CACHECTL_VERBOSE: "1"}),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            encoding="utf-8",
        )
        codes: list[int] = []
        try:
            assert process.stdout is not None
            first = process.stdout.readline()
            self.assertIn("listening on http://127.0.0.1:", first)
            base = first.split(" on ")[1].split(" ")[0]
            for method, path, token in (
                (HttpMethod.GET, "/health", self.token),
                (HttpMethod.POST, "/sweep", self.token),
                (HttpMethod.GET, "/health", None),
            ):
                request = urllib.request.Request(
                    base + path, method=method.value, data=body_for(method)
                )
                if token is not None:
                    request.add_header("Authorization", f"Bearer {token}")
                try:
                    with urllib.request.urlopen(request, timeout=10) as response:
                        codes.append(response.status)
                except urllib.error.HTTPError as error:
                    codes.append(error.code)
                    error.close()
        finally:
            process.terminate()
            out, err = process.communicate(timeout=10)
        return codes, first + out + err

    def test_a_server_with_only_the_single_token_works_as_before(self):
        codes, output = self.serve_and_probe([], self.token)
        self.assertEqual(codes, [200, 200, 401])
        self.assertIn("/health", output)
        self.assertNotIn(self.token, output)

    def test_a_policy_server_applies_the_policy(self):
        codes, output = self.serve_and_probe(["--access-policy", self.policy()], "")
        self.assertEqual(codes, [200, 403, 401])
        self.assertNotIn(self.token, output)


if __name__ == "__main__":
    unittest.main()
