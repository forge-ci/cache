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

# Part of every fingerprint: raise it when the computation below changes.
FINGERPRINT_VERSION = 1
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


@dataclass(frozen=True, order=True)
class Setting:
    name: str
    value: str


@dataclass(frozen=True)
class DependencyInputs:
    """`settings` is everything else that changes the output: profile, features, flags."""

    lockfile: bytes
    toolchain: str
    target: str
    settings: tuple[Setting, ...]

    def __post_init__(self) -> None:
        # An empty value here means it was not found, and then different builds
        # would share a fingerprint.
        if not self.lockfile or not self.toolchain.strip() or not self.target.strip():
            raise ValueError("lockfile, toolchain and target must not be empty")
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
                hashlib.sha256(inputs.lockfile).hexdigest(),
                inputs.toolchain,
                inputs.target,
                [[setting.name, setting.value] for setting in sorted(inputs.settings)],
            ]
        )
        return cls(f"sha256:{hashlib.sha256(canonical.encode()).hexdigest()}")


__all__ = ["FINGERPRINT_VERSION", "DependencyInputs", "Fingerprint", "Setting"]
