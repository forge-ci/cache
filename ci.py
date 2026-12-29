#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.13"
# dependency = []
# ///
"""The repo's gate: `./ci.py` runs everything, `./ci.py <gate>` runs one lane.

Lanes:
    test       the manifest/chain/store/server suites (no network, no btrfs needed)
    lint       Python lint via `ruff check`, `ruff format --check`, and `pyrighter` + `zccache fp`
    rust-lint  Rust fmt + clippy exclusively via `soldr lint rust --check` + `zccache fp`
    rust       the Rust crate plus the shared conformance corpus
    all        every lane (the default)
"""

from __future__ import annotations

import shlex
import shutil
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

from cachelib._env import EnvKey, child_env, get_env_flag, set_env

ROOT = Path(__file__).resolve().parent
CACHE_DIR = ROOT / ".cache"
RUFF_SPEC = "ruff==0.15.18"
PYRIGHTER_WHL = (
    "https://github.com/forge-ci/pyrighter/releases/download/v0.4.0/"
    "pyrighter-0.4.0-py3-none-any.whl"
)


def run(
    command: list[str],
    env: Mapping[EnvKey, str] | None = None,
    cwd: Path | None = None,
) -> int:
    print(f"+ {shlex.join(command)}", flush=True)
    overrides: dict[EnvKey, str] = {EnvKey.PYTHONPATH: str(ROOT)}
    if env:
        overrides.update(env)
    return subprocess.run(
        command,
        cwd=cwd or ROOT,
        env=child_env(overrides),
        check=False,
    ).returncode


def run_soldr_lint_cached(
    cache_name: str,
    soldr_args: list[str],
    *,
    cwd: Path,
    fp_root: Path,
    extensions: list[str],
    excludes: list[str],
) -> int:
    """Run `soldr lint ...` with client-side `zccache fp` fingerprint caching."""
    if not shutil.which("soldr"):
        print("soldr is required for all linting (forge-ci/ci.yml#775)", file=sys.stderr)
        return 1

    no_cache = get_env_flag(EnvKey.SOLDR_LINT_NO_CACHE)
    use_fp = not no_cache and shutil.which("zccache") is not None
    cache_file = CACHE_DIR / cache_name

    if use_fp:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fp_check = [
            "zccache",
            "fp",
            "--cache-file",
            str(cache_file),
            "check",
            "--root",
            str(fp_root),
        ]
        for ext in extensions:
            fp_check.extend(["--ext", ext])
        for excl in excludes:
            fp_check.extend(["--exclude", excl])
        fp_res = subprocess.run(fp_check, cwd=ROOT, check=False)
        if fp_res.returncode == 1:
            return 0

    code = run(["soldr", "lint", *soldr_args], cwd=cwd)

    if use_fp:
        mark = "mark-success" if code == 0 else "mark-failure"
        subprocess.run(
            ["zccache", "fp", "--cache-file", str(cache_file), mark],
            cwd=ROOT,
            check=False,
        )

    return code


def gate_test() -> int:
    return run([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-t", "."])


def gate_lint() -> int:
    """Python lint via `ruff check`, `ruff format --check`, and `pyrighter --baselinemode lock`."""
    if not shutil.which("uv"):
        print("uv is required for Python linting", file=sys.stderr)
        return 1

    no_cache = get_env_flag(EnvKey.SOLDR_LINT_NO_CACHE)
    use_fp = not no_cache and shutil.which("zccache") is not None
    cache_file = CACHE_DIR / "python-lint.json"

    if use_fp:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fp_check = [
            "zccache",
            "fp",
            "--cache-file",
            str(cache_file),
            "check",
            "--root",
            str(ROOT),
            "--ext",
            "py",
            "--ext",
            "pyi",
            "--ext",
            "toml",
            "--ext",
            "json",
            "--exclude",
            ".cache",
            "--exclude",
            ".cachectl",
            "--exclude",
            ".git",
            "--exclude",
            ".pytest_cache",
            "--exclude",
            ".ruff_cache",
            "--exclude",
            "__pycache__",
            "--exclude",
            "rust",
        ]
        fp_res = subprocess.run(fp_check, cwd=ROOT, check=False)
        if fp_res.returncode == 1:
            return 0

    # setup-soldr@v0 currently ships soldr v0.9.70 (predates forge-ci/soldr#5777
    # native pyrighter and root-less pyproject.toml lint config); consolidate
    # back onto `soldr lint python --check` once setup-soldr@v0 ships v0.9.71+.
    ruff_check_cmd = [
        "uv",
        "run",
        "--no-project",
        "--with",
        RUFF_SPEC,
        "ruff",
        "check",
        ".",
    ]  # ci-lint: allow GEN-039 setup-soldr@v0 v0.9.70 lacks soldr#5777 pyrighter / root-less pyproject config
    ruff_fmt_cmd = [
        "uv",
        "run",
        "--no-project",
        "--with",
        RUFF_SPEC,
        "ruff",
        "format",
        "--check",
        ".",
    ]  # ci-lint: allow GEN-039 setup-soldr@v0 v0.9.70 lacks soldr#5777 pyrighter / root-less pyproject config
    pyrighter_cmd = [  # ci-lint: allow GEN-039 setup-soldr@v0 v0.9.70 lacks soldr#5777 pyrighter / root-less pyproject config
        "uv",
        "run",
        "--no-project",
        "--python",
        "3.14",
        "--with",
        PYRIGHTER_WHL,
        "pyrighter",
        "--baselinemode",
        "lock",
    ]
    commands = [ruff_check_cmd, ruff_fmt_cmd, pyrighter_cmd]
    code = 0
    for cmd in commands:
        code = run(cmd, cwd=ROOT)
        if code != 0:
            break

    if use_fp:
        mark = "mark-success" if code == 0 else "mark-failure"
        subprocess.run(
            ["zccache", "fp", "--cache-file", str(cache_file), mark],
            cwd=ROOT,
            check=False,
        )

    return code


def gate_rust_lint() -> int:
    """Rust formatting and Clippy lint exclusively via `soldr lint rust --check` + `zccache fp`."""
    manifest = ROOT / "rust" / "Cargo.toml"
    if not manifest.exists():
        print("no rust/ crate; skipping", file=sys.stderr)
        return 0
    return run_soldr_lint_cached(
        "soldr-lint-rust.json",
        ["rust", "--check"],
        cwd=ROOT / "rust",
        fp_root=ROOT / "rust",
        extensions=["rs", "toml", "lock"],
        excludes=[".cache", ".git", "target"],
    )


def gate_rust() -> int:
    """The crate plus the corpus both implementations are held to.

    `cargo` is hook-blocked in this estate, so go through soldr; fall back to
    cargo only where soldr is absent (a bare clone on a foreign host).
    """
    manifest = ROOT / "rust" / "Cargo.toml"
    if not manifest.exists():
        print("no rust/ crate; skipping", file=sys.stderr)
        return 0
    for driver in (["soldr", "cargo"], ["cargo"]):
        if shutil.which(driver[0]):
            return run(
                [*driver, "test", "--manifest-path", str(manifest), "--", "--quiet"],
                cwd=ROOT / "rust",
            )
    print("no cargo available; skipping the rust lane", file=sys.stderr)
    return 0


GATES = {
    "test": gate_test,
    "lint": gate_lint,
    "rust-lint": gate_rust_lint,
    "rust": gate_rust,
}


def main(argv: list[str]) -> int:
    args = argv[1:]
    if "--no-cache" in args:
        set_env(EnvKey.SOLDR_LINT_NO_CACHE, "1")
        args = [arg for arg in args if arg != "--no-cache"]
    requested = args or ["all"]
    lanes = list(GATES) if requested == ["all"] else requested
    failed: list[str] = []
    for lane in lanes:
        if lane not in GATES:
            print(
                f"unknown gate {lane!r}; known: {', '.join(GATES)}, all",
                file=sys.stderr,
            )
            return 2
        if GATES[lane]() != 0:
            failed.append(lane)
    if failed:
        print(f"gates failed: {', '.join(failed)}", file=sys.stderr)
        return 1
    print(f"gates passed: {', '.join(lanes)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
