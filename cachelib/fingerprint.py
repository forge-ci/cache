"""What the dependencies of a build depend on, as one comparable value.

Two builds with the same fingerprint need the same compiled dependencies, so the
second one has nothing to upload. It is computed from content only. File times
say when a checkout happened, not what is in it.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass

import tomllib

# Part of every fingerprint: raise it when the computation below changes.
FINGERPRINT_VERSION = 1
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


@dataclass(frozen=True, order=True)
class Setting:
    name: str
    value: str


@dataclass(frozen=True)
class DependencyInputs:
    """`settings` is everything else that changes the output: profile, features, flags.

    `dependencies` names the third-party dependencies and nothing else. For Cargo
    pass `cargo_dependencies(lockfile)`, not the lockfile: that also holds the
    project's own version, so every release would look like new dependencies.
    """

    dependencies: bytes
    toolchain: str
    target: str
    settings: tuple[Setting, ...]

    def __post_init__(self) -> None:
        # An empty value here means it was not found, and then different builds
        # would share a fingerprint.
        if not self.dependencies or not self.toolchain.strip() or not self.target.strip():
            raise ValueError("dependencies, toolchain and target must not be empty")
        if len({setting.name for setting in self.settings}) != len(self.settings):
            raise ValueError("a build setting is given twice")


@dataclass(frozen=True)
class Fingerprint:
    digest: str

    def __post_init__(self) -> None:
        if _DIGEST.fullmatch(self.digest) is None:
            raise ValueError("a fingerprint is sha256:<64 lowercase hex digits>")

    @classmethod
    def of(cls, inputs: DependencyInputs) -> Fingerprint:
        canonical = json.dumps(
            [
                FINGERPRINT_VERSION,
                hashlib.sha256(inputs.dependencies).hexdigest(),
                inputs.toolchain,
                inputs.target,
                [[setting.name, setting.value] for setting in sorted(inputs.settings)],
            ]
        )
        return cls(f"sha256:{hashlib.sha256(canonical.encode()).hexdigest()}")


class LockfileError(ValueError):
    """A Cargo.lock this module cannot read; the caller treats it as changed."""


@dataclass(frozen=True, order=True)
class _Package:
    name: str
    version: str
    origin: str  # the registry or git URL; empty for a local package
    checksum: str
    edges: tuple[str, ...]


def _text(raw: dict[str, object], name: str, required: bool = False) -> str:  # pyrighter: edge
    value = raw.get(name, "")
    if not isinstance(value, str) or (required and not value):
        raise LockfileError(f"a package has no valid {name}")
    return value


def _package(raw: object) -> _Package:  # pyrighter: edge
    if not isinstance(raw, dict):
        raise LockfileError("a package must be a table")
    edges: object = raw.get("dependencies", [])
    if not isinstance(edges, list) or not all(isinstance(edge, str) for edge in edges):
        raise LockfileError("dependencies must be a list of strings")
    return _Package(
        _text(raw, "name", required=True),
        _text(raw, "version", required=True),
        _text(raw, "source"),
        _text(raw, "checksum"),
        tuple(edges),
    )


def cargo_dependencies(lockfile: bytes) -> bytes:  # pyrighter: edge
    """The dependencies in a Cargo.lock, without the versions of local packages.

    A package without a `source` belongs to the project (workspace member or path
    dependency). It keeps its name and edges, since those decide what is built.
    """
    try:
        document = tomllib.loads(lockfile.decode())
    except (UnicodeDecodeError, tomllib.TOMLDecodeError):
        raise LockfileError("Cargo.lock is not valid TOML") from None
    raw: object = document.get("package")
    if not isinstance(raw, list) or not raw:
        raise LockfileError("Cargo.lock lists no packages")
    packages = [_package(item) for item in raw]
    # Cargo writes `name version` where the name alone is ambiguous.
    local = {f"{p.name} {p.version}": f"{p.name} (local)" for p in packages if not p.origin}
    return json.dumps(
        sorted(
            [
                p.name,
                p.version if p.origin else "(local)",
                p.origin,
                p.checksum,
                sorted(local.get(edge, edge) for edge in p.edges),
            ]
            for p in packages
        )
    ).encode()


__all__ = [
    "FINGERPRINT_VERSION",
    "DependencyInputs",
    "Fingerprint",
    "LockfileError",
    "Setting",
    "cargo_dependencies",
]
