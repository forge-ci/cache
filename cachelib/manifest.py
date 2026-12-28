"""Manifests: one JSON document per cache layer, named by an ordered integer.

A distributed index is only usable if "find the newest entry for this key" is
cheap without a coordinator. It is cheap when the entries live under one prefix
and their names sort in publish order:

    <repo>/<family>/<platform>/s000001.json
    <repo>/<family>/<platform>/s000002.json

Every backend this store targets -- a filesystem, S3, an OCI registry -- lists
by prefix and returns keys in lexicographic order, so the newest entry is the
last line of one listing. No read-modify-write of a shared index file, no
database, and concurrent publishers cannot corrupt each other: the sequence
number is chosen from the same listing, and losing a race costs a retry, not a
torn document.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import TypedDict

SCHEMA = 1
SEQ_DIGITS = 6


class ManifestError(ValueError):
    """A manifest that cannot be trusted to name a restorable layer."""


class LayerKind(Enum):
    FULL = "full"
    DELTA = "delta"

    @classmethod
    def parse(cls, value: LayerKind | str) -> LayerKind:
        if isinstance(value, cls):
            return value
        try:
            return cls(value)
        except ValueError as error:
            raise ManifestError(
                f"kind must be {cls.FULL.value!r} or {cls.DELTA.value!r}, got {value!r}"
            ) from error


FULL = LayerKind.FULL
DELTA = LayerKind.DELTA


class KeyWire(TypedDict):
    repo: str
    family: str
    platform: str


class ManifestWire(TypedDict):
    bytes: int
    created_at: str
    digest: str
    entries: int | None
    identity: str
    key: KeyWire
    kind: str
    parent: str | None
    ref: str
    run_id: str
    schema: int
    seq: int
    source_sha: str
    tool: str


def _expect_str(raw: Mapping[str, object], field_name: str, default: str | None = None) -> str:
    value = raw.get(field_name, default)
    if not isinstance(value, str):
        raise ManifestError(f"manifest field {field_name!r} must be a string")
    return value


def _expect_optional_str(raw: Mapping[str, object], field_name: str) -> str | None:
    value = raw.get(field_name)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ManifestError(f"manifest field {field_name!r} must be a string or null")
    return value


def _expect_int(raw: Mapping[str, object], field_name: str, default: int | None = None) -> int:
    value = raw.get(field_name, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ManifestError(f"manifest field {field_name!r} must be an integer")
    return value


def _expect_optional_int(raw: Mapping[str, object], field_name: str) -> int | None:
    value = raw.get(field_name)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ManifestError(f"manifest field {field_name!r} must be an integer or null")
    return value


def seq_name(seq: int) -> str:
    if seq < 1:
        raise ManifestError(f"sequence numbers start at 1, got {seq}")
    return f"s{seq:0{SEQ_DIGITS}d}"


def parse_seq(name: str) -> int:
    """`s000123` / `s000123.json` -> 123. Anything else is not an entry."""
    stem = name.removesuffix(".json")
    if not stem.startswith("s") or not stem[1:].isdigit():
        raise ManifestError(f"{name!r} is not a cache entry name")
    return int(stem[1:])


@dataclass(frozen=True)
class Key:
    """What a cache belongs to. `family` is the build type, not the workflow."""

    repo: str
    family: str
    platform: str

    def __post_init__(self) -> None:
        for name, value in (
            ("repo", self.repo),
            ("family", self.family),
            ("platform", self.platform),
        ):
            if not value or value != value.strip():
                raise ManifestError(f"bad {name} {value!r}")
            segments = value.split("/")
            if any(segment in ("", ".", "..") for segment in segments):
                raise ManifestError(f"bad {name} {value!r}: empty or escaping segment")
            # `owner/name` is the only place a slash may appear; the prefix is
            # built from these three fields, so a stray slash would move a key.
            if name != "repo" and len(segments) != 1:
                raise ManifestError(f"bad {name} {value!r}: a slash would nest the key")
            if name == "repo" and len(segments) != 2:
                raise ManifestError(f"bad repo {value!r}: expected owner/name")

    @property
    def prefix(self) -> str:
        return f"{self.repo}/{self.family}/{self.platform}"

    def entry(self, seq: int) -> str:
        return f"{self.prefix}/{seq_name(seq)}"

    def tag(self, seq: int) -> str:
        """OCI tag: the key is in the repository name, so the tag is the seq."""
        return seq_name(seq)

    def to_wire(self) -> KeyWire:
        return {"repo": self.repo, "family": self.family, "platform": self.platform}

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> Key:
        return cls(
            repo=_expect_str(raw, "repo"),
            family=_expect_str(raw, "family"),
            platform=_expect_str(raw, "platform"),
        )


@dataclass(frozen=True)
class Manifest:
    """One layer: either a full tree or a delta from `parent`."""

    key: Key
    seq: int
    identity: str
    kind: LayerKind
    digest: str
    bytes: int
    created_at: str
    parent: str | None = None
    ref: str = ""
    source_sha: str = ""
    run_id: str = ""
    entries: int | None = None
    tool: str = "cachectl"
    schema: int = SCHEMA

    def __post_init__(self) -> None:
        if not isinstance(self.kind, LayerKind):
            raise ManifestError(
                f"kind must be {FULL.value!r} or {DELTA.value!r}, got {self.kind!r}"
            )
        if self.kind is DELTA and not self.parent:
            raise ManifestError("a delta layer must name its parent")
        if self.kind is FULL and self.parent:
            raise ManifestError("a full layer cannot have a parent")
        if not self.digest.startswith("sha256:") or len(self.digest) != len("sha256:") + 64:
            raise ManifestError(f"digest must be sha256:<64 hex>, got {self.digest!r}")
        if not self.identity:
            raise ManifestError("identity is the compatibility contract; it cannot be empty")

    def to_wire(self) -> ManifestWire:
        return {
            "bytes": self.bytes,
            "created_at": self.created_at,
            "digest": self.digest,
            "entries": self.entries,
            "identity": self.identity,
            "key": self.key.to_wire(),
            "kind": self.kind.value,
            "parent": self.parent,
            "ref": self.ref,
            "run_id": self.run_id,
            "schema": self.schema,
            "seq": self.seq,
            "source_sha": self.source_sha,
            "tool": self.tool,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_wire(), indent=2, sort_keys=True) + "\n"

    @classmethod
    def from_mapping(cls, key: Key, raw: Mapping[str, object]) -> Manifest:
        raw_kind = raw.get("kind")
        if not isinstance(raw_kind, (LayerKind, str)):
            raise ManifestError(f"kind must be {FULL.value!r} or {DELTA.value!r}, got {raw_kind!r}")
        return cls(
            key=key,
            seq=_expect_int(raw, "seq"),
            identity=_expect_str(raw, "identity"),
            kind=LayerKind.parse(raw_kind),
            digest=_expect_str(raw, "digest"),
            bytes=_expect_int(raw, "bytes"),
            created_at=_expect_str(raw, "created_at"),
            parent=_expect_optional_str(raw, "parent"),
            ref=_expect_str(raw, "ref", ""),
            source_sha=_expect_str(raw, "source_sha", ""),
            run_id=_expect_str(raw, "run_id", ""),
            entries=_expect_optional_int(raw, "entries"),
            tool=_expect_str(raw, "tool", "cachectl"),
            schema=_expect_int(raw, "schema", SCHEMA),
        )

    @classmethod
    def from_json(cls, text: str) -> Manifest:
        parsed: object = json.loads(text)
        if not isinstance(parsed, dict):
            raise ManifestError("manifest must be a JSON object")
        raw_key = parsed.get("key")
        if not isinstance(raw_key, dict):
            raise ManifestError("manifest is missing its key")
        key = Key.from_mapping(raw_key)
        return cls.from_mapping(key, parsed)


def order(manifests: list[Manifest]) -> list[Manifest]:
    """Oldest first. Sequence numbers are publish order, so this is the chain."""
    return sorted(manifests, key=lambda m: m.seq)


def newest(manifests: list[Manifest]) -> Manifest | None:
    ordered = order(manifests)
    return ordered[-1] if ordered else None


def for_identity(manifests: list[Manifest], identity: str) -> list[Manifest]:
    """The subset a consumer may legally restore. Identity is exact."""
    return [m for m in order(manifests) if m.identity == identity]


def next_seq(manifests: list[Manifest]) -> int:
    """One past the highest published entry for the key."""
    current = newest(manifests)
    return (current.seq + 1) if current else 1


def chain_of(manifests: list[Manifest], tip: Manifest) -> list[Manifest]:
    """Base -> tip, following `parent` by digest.

    Returns [] when the chain is incomplete (a missing ancestor, a digest that
    names no entry, a cycle). An incomplete chain is a cache miss, never a
    partial restore: applying deltas to the wrong base silently corrupts the
    tree, which is worse than a cold build.
    """
    by_digest = {m.digest: m for m in manifests}
    walk: list[Manifest] = [tip]
    seen = {tip.digest}
    while walk[-1].kind is DELTA:
        parent = by_digest.get(walk[-1].parent or "")
        if parent is None or parent.digest in seen:
            return []
        seen.add(parent.digest)
        walk.append(parent)
    return list(reversed(walk))


@dataclass(frozen=True)
class Entry:
    """A manifest plus where its bytes are, as a backend reports them."""

    manifest: Manifest
    location: str = ""
    extra: tuple[tuple[str, str], ...] = ()
