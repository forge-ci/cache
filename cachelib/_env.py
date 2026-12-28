"""Typed environment variable access and child-process environment construction.

All production reads/writes of `os.environ` go through this module and `EnvKey`,
whose members mirror `docs/env.json`.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from enum import Enum

_TRUTHY = frozenset({"1", "true", "yes", "on"})
_FALSY = frozenset({"0", "false", "no", "off", ""})


class EnvKey(Enum):
    CACHECTL_MAX_PUBLISH_BYTES = "CACHECTL_MAX_PUBLISH_BYTES"
    CACHECTL_REGISTRY_TOKEN = "CACHECTL_REGISTRY_TOKEN"
    CACHECTL_TEST_REGISTRY = "CACHECTL_TEST_REGISTRY"
    CACHECTL_TEST_REGISTRY_SCHEME = "CACHECTL_TEST_REGISTRY_SCHEME"
    CACHECTL_TOKEN = "CACHECTL_TOKEN"
    CACHECTL_VERBOSE = "CACHECTL_VERBOSE"
    CARGO_TERM_COLOR = "CARGO_TERM_COLOR"
    PYTHONPATH = "PYTHONPATH"
    SOLDR_LINT_NO_CACHE = "SOLDR_LINT_NO_CACHE"


def get_env(key: EnvKey, default: str = "") -> str:
    return os.environ.get(key.value, default)


def get_env_optional(key: EnvKey) -> str | None:
    return os.environ.get(key.value)


def get_env_int(key: EnvKey, default: int) -> int:
    raw = os.environ.get(key.value)
    if raw is None or raw == "":
        return default
    return int(raw)


def get_env_flag(key: EnvKey, default: bool = False) -> bool:
    raw = os.environ.get(key.value)
    if raw is None:
        return default
    lowered = raw.strip().lower()
    if lowered in _TRUTHY:
        return True
    if lowered in _FALSY:
        return False
    return bool(lowered)


def set_env(key: EnvKey, value: str) -> None:
    os.environ[key.value] = value


def child_env(overrides: Mapping[EnvKey, str] | None = None) -> dict[str, str]:
    """Build a subprocess environment map from the current process env plus typed overrides."""
    merged = dict(os.environ)
    if overrides:
        for key, value in overrides.items():
            merged[key.value] = value
    return merged


__all__ = [
    "EnvKey",
    "child_env",
    "get_env",
    "get_env_flag",
    "get_env_int",
    "get_env_optional",
    "set_env",
]
