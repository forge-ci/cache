"""Who may do what: bearer tokens mapped to an access level and a scope.

Three levels, each including the one before it:

    read     open a session, ask for a restore, download the layers it names
    publish  add layers
    admin    everything in the store: sweep, and blobs that belong to no repository

`read` and `publish` always carry the repositories and families they apply to.
`admin` covers the whole store, so it carries no scope.

The policy file holds the SHA-256 of each token, never a token. It is parsed
here, once, at startup. Anything unexpected in it is a `PolicyError`, and a
server without a valid policy does not start. Messages name the grant by its
position and never quote the file, because the likely mistake is a raw token
pasted where its digest belongs.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import re
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

import tomllib

from .manifest import Key

ANY = "*"
_NAME = re.compile(r"[A-Za-z0-9._-]+")
_DIGEST = re.compile(r"[0-9a-f]{64}")
_BEARER = "Bearer "
# The store keeps these directories beside the repository owners.
_STORE_DIRECTORIES = frozenset({"blobs", "layers"})


class PolicyError(ValueError):
    """An access policy that cannot be trusted; the server must not start with it."""


class Access(Enum):
    READ = "read"
    PUBLISH = "publish"
    ADMIN = "admin"

    @classmethod
    def parse(cls, value: str) -> Access:
        try:
            return cls(value)
        except ValueError:
            raise PolicyError("access must be 'read', 'publish' or 'admin'") from None

    def to_wire(self) -> str:
        return self.value

    def covers(self, needed: Access) -> bool:
        return _LADDER.index(self) >= _LADDER.index(needed)


_LADDER = (Access.READ, Access.PUBLISH, Access.ADMIN)


def _literal(value: str) -> bool:
    return _NAME.fullmatch(value) is not None and value not in (".", "..")


@dataclass(frozen=True)
class Scope:
    """One repository (or every repository of one owner) and one family (or all).

    `*` stands for a whole name and nothing less. Partial patterns such as
    `release*` are refused, because they also match names nobody thought of.
    """

    owner: str
    name: str
    family: str

    @classmethod
    def parse(cls, repo: str, family: str) -> Scope:
        owner, _, name = repo.partition("/")
        if not _literal(owner) or owner in _STORE_DIRECTORIES:
            raise PolicyError("repo must start with one literal owner")
        if name != ANY and not _literal(name):
            raise PolicyError("repo must be 'owner/name' or 'owner/*'")
        if family != ANY and not _literal(family):
            raise PolicyError("family must be one literal name or '*'")
        return cls(owner, name, family)

    def permits(self, key: Key) -> bool:
        owner, _, name = key.repo.partition("/")
        return owner == self.owner and self.name in (ANY, name) and self.family in (ANY, key.family)

    @property
    def key_pattern(self) -> str:
        """Glob for the key directories of this scope, relative to a store root."""
        return f"{self.owner}/{self.name}/{self.family}/*"


@dataclass(frozen=True)
class Grant:
    label: str
    access: Access
    scopes: tuple[Scope, ...] = ()

    def permits(self, key: Key) -> bool:
        return self.access is Access.ADMIN or any(scope.permits(key) for scope in self.scopes)


@dataclass(frozen=True)
class Credential:
    token_digest: bytes
    grant: Grant


def token_digest(token: str) -> bytes:
    return hashlib.sha256(token.encode("utf-8", "surrogateescape")).digest()


@dataclass(frozen=True)
class AccessPolicy:
    """`anonymous` is set only when the server runs without any authentication."""

    credentials: tuple[Credential, ...] = ()
    anonymous: Grant | None = None

    @property
    def authenticated(self) -> bool:
        return self.anonymous is None

    def authenticate(self, authorization: str) -> Grant | None:
        """The grant for an `Authorization` header, or None for a 401."""
        if self.anonymous is not None:
            return self.anonymous
        if not authorization.startswith(_BEARER):
            return None
        presented = token_digest(authorization.removeprefix(_BEARER))
        found: Grant | None = None
        # No early exit: the time must not depend on which credential matched.
        for credential in self.credentials:
            if hmac.compare_digest(presented, credential.token_digest):
                found = credential.grant
        return found


def single_token_policy(token: str) -> AccessPolicy:
    """`CACHECTL_TOKEN` alone: its holder may do everything, no token means no check."""
    token = token.strip()
    everything = Grant("single token" if token else "anonymous", Access.ADMIN)
    if not token:
        return AccessPolicy(anonymous=everything)
    return AccessPolicy(credentials=(Credential(token_digest(token), everything),))


def load_policy(path: Path) -> AccessPolicy:
    return _parse_policy(_read_private(path))


def _read_private(path: Path) -> str:
    try:
        with path.open("rb") as file:
            # Checked on the open file, so it cannot be swapped after the check.
            status = os.fstat(file.fileno())
            if not stat.S_ISREG(status.st_mode):
                raise PolicyError("access policy must be a regular file")
            if status.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
                raise PolicyError("access policy must not be group- or world-writable")
            if status.st_uid not in (0, os.geteuid()):
                raise PolicyError("access policy must belong to root or the server's user")
            return file.read().decode()
    except OSError as error:
        raise PolicyError(f"cannot read the access policy: {error.strerror}") from None
    except UnicodeDecodeError:
        raise PolicyError("access policy is not UTF-8") from None


def _only_keys(  # pyrighter: edge
    table: Mapping[str, object], allowed: frozenset[str], where: str
) -> None:
    if not table.keys() <= allowed:
        raise PolicyError(f"{where} has an unknown key; allowed: {', '.join(sorted(allowed))}")


def _string(table: Mapping[str, object], name: str, where: str) -> str:  # pyrighter: edge
    value = table.get(name)
    if not isinstance(value, str) or not value.strip():
        raise PolicyError(f"{where} needs a non-empty string {name!r}")
    return value


def _parse_policy(text: str) -> AccessPolicy:
    try:
        document = tomllib.loads(text)
    except tomllib.TOMLDecodeError:
        raise PolicyError("access policy is not valid TOML") from None
    _only_keys(document, frozenset({"grant"}), "access policy")
    grants: object = document.get("grant")
    if not isinstance(grants, list) or not grants:
        raise PolicyError("access policy needs at least one [[grant]]")
    credentials = tuple(_parse_grant(raw, f"grant {n}") for n, raw in enumerate(grants, 1))
    if len({credential.token_digest for credential in credentials}) != len(credentials):
        raise PolicyError("two grants have the same token_sha256")
    if len({credential.grant.label for credential in credentials}) != len(credentials):
        raise PolicyError("two grants have the same label")
    return AccessPolicy(credentials=credentials)


def _parse_grant(raw: object, where: str) -> Credential:
    if not isinstance(raw, dict):
        raise PolicyError(f"{where} must be a table")
    _only_keys(raw, frozenset({"label", "access", "token_sha256", "scopes"}), where)
    label = _string(raw, "label", where)
    access = Access.parse(_string(raw, "access", where))
    digest = _string(raw, "token_sha256", where)
    if _DIGEST.fullmatch(digest) is None:
        raise PolicyError(f"{where}: token_sha256 must be 64 lowercase hex digits")
    scopes = _parse_scopes(raw.get("scopes"), access, where)
    return Credential(bytes.fromhex(digest), Grant(label, access, scopes))


def _parse_scopes(raw: object, access: Access, where: str) -> tuple[Scope, ...]:
    if access is Access.ADMIN:
        if raw is not None:
            raise PolicyError(f"{where}: admin covers the whole store and takes no scopes")
        return ()
    if not isinstance(raw, list) or not raw:
        raise PolicyError(f"{where}: {access.to_wire()} needs at least one scope")
    scopes: list[Scope] = []
    for item in raw:
        if not isinstance(item, dict):
            raise PolicyError(f"{where}: a scope must be a table")
        _only_keys(item, frozenset({"repo", "family"}), f"{where} scope")
        try:
            scope = Scope.parse(_string(item, "repo", where), _string(item, "family", where))
        except PolicyError as error:
            raise PolicyError(f"{where}: {error}") from None
        scopes.append(scope)
    return tuple(scopes)


__all__ = [
    "Access",
    "AccessPolicy",
    "Credential",
    "Grant",
    "PolicyError",
    "Scope",
    "load_policy",
    "single_token_policy",
    "token_digest",
]
