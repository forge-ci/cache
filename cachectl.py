#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.14"
# ///
"""cachectl: publish and restore a build cache as a delta chain.

    # what would a publish do?
    cachectl.py plan   --repo obs-rust/obs-studio --family app \\
                       --platform linux-x64 --identity "$IDENTITY"

    # publish a layer (a `btrfs send` stream, or a tar+zstd made by `pack`)
    cachectl.py push   ...same key... --stream layer.stream [--ref refs/heads/master]

    # restore the newest compatible chain into a directory
    cachectl.py pull   ...same key... --identity "$IDENTITY" --dest out/ --apply tar

Stores: `--store dir=/path` (reference implementation, default `.cachectl`) or
`--store oci` (registry; needs CACHECTL_REGISTRY_TOKEN, see docs/design.md).
"""

from __future__ import annotations

import argparse
import json
import sys
import tarfile
import tempfile
import time
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path

from cachelib import (
    FileStore,
    Key,
    ManifestError,
    OciStore,
    Registry,
    RegistryScheme,
    Snapshotter,
    digest_of,
    plan_push,
    plan_restore,
)
from cachelib.chain import describe
from cachelib.publish import publish_layer
from cachelib.retention import (  # noqa: F401
    DEFAULT_MAX_IDLE_S,
    SweepPlan,
    apply_sweep,
    idle_limit,
    plan_sweep,
    sweep_all,
)


class ApplyMode(Enum):
    TAR = "tar"
    BTRFS = "btrfs"
    NONE = "none"


class CommandName(Enum):
    PLAN = "plan"
    PUSH = "push"
    PULL = "pull"
    LIST = "list"
    PRUNE = "prune"
    PACK = "pack"


def key_from(args: argparse.Namespace) -> Key:
    if not (args.repo and args.family and args.platform):
        raise SystemExit("--repo, --family and --platform are required (or --all for every key)")
    return Key(args.repo, args.family, args.platform)


def store_from(args: argparse.Namespace, key: Key | None):
    if args.store == "oci":
        if key is None:
            raise SystemExit("--store oci needs one key; --all works on a directory store")
        raw_scheme = getattr(args, "registry_scheme", RegistryScheme.HTTPS.value)
        return OciStore(
            Registry(
                host=args.registry,
                namespace=args.namespace,
                scheme=RegistryScheme.parse(raw_scheme),
            ),
            key,
        )
    _, _, path = args.store.partition("=")
    return FileStore(Path(path or ".cachectl"))


def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def pack(directory: Path, out: Path) -> int:
    """A full layer for hosts without btrfs: sorted tar inside zstd."""
    script = [
        sys.executable,
        "-c",
        """
import sys, tarfile, pathlib
from compression import zstd
directory, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
entries = sorted(p for p in directory.rglob('*'))
with out.open('wb') as raw, zstd.open(raw, 'wb') as compressed:
    with tarfile.open(fileobj=compressed, mode='w|') as tar:
        for path in entries:
            info = tar.gettarinfo(str(path), arcname=path.relative_to(directory).as_posix())
            info.uid, info.gid, info.uname, info.gname = 0, 0, '', ''
            if info.isreg():
                with path.open('rb') as handle:
                    tar.addfile(info, handle)
            else:
                tar.addfile(info)
""",
    ]
    import subprocess

    subprocess.run([*script, str(directory), str(out)], check=True)
    return out.stat().st_size


def unpack(stream: Path, directory: Path) -> int:
    from compression import zstd

    directory.mkdir(parents=True, exist_ok=True)
    count = 0
    with zstd.open(stream, "rb") as decompressed:
        with tarfile.open(fileobj=decompressed, mode="r|") as tar:
            for member in tar:
                tar.extract(member, directory, filter="data")
                count += 1
    return count


def command_plan(args: argparse.Namespace) -> int:
    key = key_from(args)
    store = store_from(args, key)
    entries = store.entries(key)
    push = plan_push(entries, key, args.identity)
    print(f"publish: {push.kind.value} s{push.seq:06d} ({push.reason})")
    if push.parent is not None:
        print(f"parent: {push.parent.digest}")
    restore = plan_restore(entries, args.identity)
    print(f"restore: {describe(restore)}")
    return 0


def command_push(args: argparse.Namespace) -> int:
    key = key_from(args)
    store = store_from(args, key)
    try:
        manifest = publish_layer(
            store,
            key,
            args.identity,
            Path(args.stream),
            ref=args.ref,
            source_sha=args.sha,
            run_id=args.run_id,
        )
    except FileNotFoundError as error:
        raise SystemExit(str(error)) from error
    print(
        f"published {manifest.kind.value} s{manifest.seq:06d} {manifest.digest} "
        f"({manifest.bytes} B) for {key.prefix} identity {args.identity}"
    )
    return 0


def command_pull(args: argparse.Namespace) -> int:
    key = key_from(args)
    store = store_from(args, key)
    plan = plan_restore(store.entries(key), args.identity, args.pin)
    if not plan.hit:
        print(f"miss: {plan.reason}", file=sys.stderr)
        return 3
    apply_mode = ApplyMode(args.apply)
    destination = Path(args.dest)
    with tempfile.TemporaryDirectory() as tmp:
        for index, layer in enumerate(plan.layers):
            local = store.get_blob(layer, Path(tmp) / f"layer-{index}")
            if apply_mode is ApplyMode.BTRFS:
                Snapshotter(destination.parent).receive(local, destination)
            elif apply_mode is ApplyMode.TAR:
                unpack(local, destination)
            else:
                print(
                    f"downloaded {layer.kind.value} s{layer.seq:06d} ({layer.bytes} B), not applied"
                )
    print(f"restored {key.prefix} identity {args.identity}: {describe(plan)}")
    return 0


def command_list(args: argparse.Namespace) -> int:
    key = key_from(args)
    store = store_from(args, key)
    for manifest in store.entries(key):
        print(
            f"s{manifest.seq:06d}  {manifest.kind.value:5s}  {manifest.bytes:>12d}  "
            f"{manifest.identity}  {manifest.created_at}"
        )
    return 0


def parse_size(text: str | None) -> int | None:
    """`512MB`, `2GiB`, `1500000` -> bytes. None stays None (no cap)."""
    if text is None or text == "":
        return None
    suffixes = {
        "kb": 1 << 10,
        "kib": 1 << 10,
        "mb": 1 << 20,
        "mib": 1 << 20,
        "gb": 1 << 30,
        "gib": 1 << 30,
        "b": 1,
    }
    lowered = text.strip().lower()
    for suffix, factor in sorted(suffixes.items(), key=lambda item: -len(item[0])):
        if lowered.endswith(suffix):
            return int(float(lowered[: -len(suffix)]) * factor)
    return int(float(lowered))


def command_prune(args: argparse.Namespace) -> int:
    key = None if args.all_keys else key_from(args)
    store = store_from(args, key)
    if not args.apply:
        return prune(args, store, key)
    if not isinstance(store, FileStore):
        raise ManifestError("--apply works on a directory store only")
    from cachelib.store_lock import StoreInUse, hold_store

    try:
        # Only a server knows which chains are being restored right now.
        with hold_store(store.root, exclusive=True):
            store.track_use(time.time())
            return prune(args, store, key)
    except StoreInUse as error:
        print(f"cachectl: {error}; use POST /sweep on its server", file=sys.stderr)
        return 2


def prune(args: argparse.Namespace, store, key: Key | None) -> int:
    max_idle = args.max_idle_days * 86400 if args.max_idle_days > 0 else None
    if not isinstance(store, FileStore):
        max_idle = None  # A registry does not record uses.
    protect = {digest.strip() for digest in args.protect.split(",") if digest.strip()}
    max_bytes = parse_size(args.max_bytes)
    if key is None:
        reports = sweep_all(
            store,
            keep=args.keep,
            max_bytes=max_bytes,
            protect=protect,
            dry_run=not args.apply,
            max_idle=max_idle,
        )
        print(json.dumps([report.to_wire() for report in reports], indent=2))
        return 0
    entries = store.entries(key)
    plan = plan_sweep(
        entries,
        key,
        keep=args.keep,
        max_bytes=max_bytes,
        protect=protect,
        idle=idle_limit(store, entries, max_idle, time.time()),
    )
    report = apply_sweep(store, plan, dry_run=not args.apply)
    print(json.dumps(report.to_wire(), indent=2))
    return 0


def command_pack(args: argparse.Namespace) -> int:
    size = pack(Path(args.directory), Path(args.out))
    print(f"{args.out}: {size} B, {digest_of(Path(args.out))}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    stages = parser.add_subparsers(dest="command", required=True)
    handlers = {
        CommandName.PLAN: command_plan,
        CommandName.PUSH: command_push,
        CommandName.PULL: command_pull,
        CommandName.LIST: command_list,
        CommandName.PRUNE: command_prune,
    }
    for command in (
        CommandName.PLAN,
        CommandName.PUSH,
        CommandName.PULL,
        CommandName.LIST,
        CommandName.PRUNE,
    ):
        sub = stages.add_parser(command.value)
        # Optional so `prune --all` can sweep every key; key_from enforces them
        # everywhere a single key is required.
        sub.add_argument("--repo", default=None)
        sub.add_argument("--family", default=None)
        sub.add_argument("--platform", default=None)
        sub.add_argument("--store", default="dir=.cachectl")
        sub.add_argument("--registry", default="ghcr.io")
        sub.add_argument("--namespace", default="forge-ci")
        # A plain-http registry is a real deployment shape (localhost, private
        # mirror); https stays the default because ghcr is.
        sub.add_argument(
            "--registry-scheme",
            default=RegistryScheme.HTTPS.value,
            choices=tuple(scheme.value for scheme in RegistryScheme),
        )
        if command in (CommandName.PLAN, CommandName.PUSH, CommandName.PULL):
            sub.add_argument("--identity", required=True)
        if command is CommandName.PUSH:
            sub.add_argument("--stream", required=True)
            sub.add_argument("--ref", default="")
            sub.add_argument("--sha", default="")
            sub.add_argument("--run-id", default="")
        if command is CommandName.PRUNE:
            sub.add_argument(
                "--all",
                dest="all_keys",
                action="store_true",
                help="sweep every key in a directory store",
            )
            sub.add_argument(
                "--keep",
                type=int,
                default=2,
                help="chains to keep per identity (a chain is a base plus its deltas)",
            )
            sub.add_argument(
                "--max-idle-days",
                type=float,
                default=DEFAULT_MAX_IDLE_S / 86400,
                help="drop chains not restored or published for this long, the newest too (0 = off)",
            )
            sub.add_argument("--max-bytes", default=None, help="e.g. 500MB, 2GiB")
            sub.add_argument("--protect", default="", help="comma-separated digests to keep")
            mode = sub.add_mutually_exclusive_group()
            mode.add_argument("--dry-run", action="store_true", help="only report (the default)")
            mode.add_argument("--apply", action="store_true", help="delete what the plan names")
        if command is CommandName.PULL:
            sub.add_argument("--dest", required=True)
            sub.add_argument(
                "--apply",
                choices=tuple(mode.value for mode in ApplyMode),
                default=ApplyMode.TAR.value,
            )
            sub.add_argument("--pin", default=None, help="restore this exact layer digest")
        sub.set_defaults(handler=handlers[command])
    pack_parser = stages.add_parser(
        CommandName.PACK.value, help="build a full tar+zstd layer from a directory"
    )
    pack_parser.add_argument("--directory", required=True)
    pack_parser.add_argument("--out", required=True)
    pack_parser.set_defaults(handler=command_pack)
    args = parser.parse_args()
    try:
        return args.handler(args)
    except ManifestError as error:
        print(f"cachectl: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
