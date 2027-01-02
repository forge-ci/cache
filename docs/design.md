# Design: a fleet-wide build cache

## What is broken today

Three stores, none of which is a cache system:

1. **GitHub Actions cache** — hard 10 GiB per repository, writes only on the
   default branch, entries immutable. In `obs-rust/obs-studio` declared families
   already reserve 9.911 GiB of the 10 GiB budget (91 MiB of headroom), so
   nothing new fits; phase A of obs-rust/obs-studio#1801 evicted the six
   app-build families (5.71 GiB) to stay inside it. Every app build now starts
   cold.
2. **A DigitalOcean Spaces bucket** — wired into 13 setup-soldr callsites in the
   same repo and exercised by **nothing**, because the tier rides the Actions
   build family (`save-cache=false` disables both) and every lane runs
   `build-cache: false`.
3. **Release assets** — `ci/precache.py` (obs-rust/obs-studio#5541) can write and
   verify a cache as an asset, but it is a per-repository script with a free-form
   identity, no chain, no retention, and no producer.

The structural consequence: **the merge queue can never fill a cache.** GitHub
gates every Actions-cache save on `push` to the default branch, so a
`merge_group` run can only consume what master already published. A repository
whose cache is empty is cold on every merge-queue run no matter how many builds
it does. That is the defect this system exists to remove.

## What this system does differently

- **Publishing is not tied to a branch.** A publish is an append-only write to a
  per-key sequence, so a merge-queue run can publish too, and the next run of the
  same identity restores it. It does need `publish` access to that key: the next
  restore takes the newest entry, so whoever can publish decides what a later
  build unpacks. See [Access control](#access-control).
- **Nothing is evicted by policy.** Entries are immutable and addressed by
  sequence. Retention is a separate, explicit sweep (`keep N newest per key`,
  plus a size cap), never a side effect of someone else's publish.
- **A miss is visible.** A restore either produces the full chain or reports a
  miss with a reason. No partially applied tree is ever reported as a hit.
- **Compatibility is explicit.** `identity` (toolchain pin, target, build
  configuration, cache schema) is part of the manifest. "Newest" only ever
  competes among entries with the same identity.
- **Deltas are filesystem-level.** A delta layer is a `btrfs send -p` stream, so
  it encodes changed extents rather than changed files. Five deltas on top of a
  base, then a new base (`MAX_DELTA_CHAIN = 5`), bounds both restore cost and
  upload size.

## Layout

```
Key     = (repo, family, platform)            e.g. (obs-rust/obs-studio, app, linux-x64)
Entry   = <key>/<seq>                          seq: s000001, s000002, ... (ordered names)
Layer   = one blob: full tree, or delta from parent
Manifest= one JSON per entry: identity, kind, parent digest, layer digest+size,
          created_at, ref, source sha, run id
```

One prefix listing per key returns every entry in publish order — that is the
entire index, and it is why no database is needed for the read path.

## Stores

| backend | entries | blobs |
|---|---|---|
| `FileStore` | `<root>/<repo>/<family>/<platform>/s%06d.json` | `<root>/blobs/sha256/<hex>` |
| `OciStore` | tag `s%06d` in `ghcr.io/forge-ci/<repo>-<family>-<platform>` | OCI layer, `application/vnd.oci.image.layer.v1.tar+zstd`, metadata in manifest annotations |

The container registry is the fleet backend because it is the one store that is
already paid for, has per-repository quota, and accepts multi-GB pushes from CI
without a 10 GiB repository-wide budget. Each key gets its own repository: the
registry v2 tag listing has no server-side prefix filter, so a shared repository
would mean paging every other key's tags to find one.

## Decisions taken (and why)

**Distributed manifests, not a database.** An ordered-name listing is O(entries)
on the read side and needs no coordinator, no schema migration, and no uptime
commitment. Concurrent publishers resolve a sequence collision by retry, not by
a lock. A database buys one thing — a transactional "give me the next number" —
and costs a service to run, monitor and back up.

*Prototype concession:* if orchestration (nightly scheduling, retention sweeps,
cross-repo fan-out) turns out to need atomic coordination, a server database is
allowed **for the orchestration plane only**, with the store path left
distributed. That decision must be revisited on evidence, not preference — see
the follow-up issue "revisit the orchestration store: DB vs distributed".

**A GitHub App, not a PAT.** Publishing needs three things a PAT cannot give
here: (a) `packages: write` scoped to a single cache namespace rather than to the
user's whole account; (b) an installation token that works from `merge_group`
runs, which have no default-branch checkout; (c) a webhook target for
`workflow_run` so a nightly precache can be driven by what actually ran, not by
a cron guess. `app/github-app-manifest.json` is the template; it is meant to be
re-created per installation org and adapted (permissions and events) as the
system grows.

**Nightly precache + branch seeding.** A fresh branch has no cache and cannot
create one under the Actions rules. The nightly job builds the common
configurations and publishes them, and a `seed` command pushes a chain onto a
ref-specific identity so a new branch's first run is warm. This is the
"pre-cache with a nightly, seed on a fresh branch" requirement, expressed as two
operations of the same store.

## Open problems

1. **btrfs availability.** Delta layers need a btrfs filesystem with snapshots.
   GitHub-hosted runners are ext4, so delta efficiency is only real on a
   self-hosted btrfs host (the Dell E640 pool). `snapshot.available()` reports
   this honestly and the tests skip rather than pretend. Until a btrfs host is
   in the pool, layers degrade to full tars and the chain is a correctness
   mechanism, not a bandwidth saving.
2. **Registry credential.** The OCI transport is implemented on both sides and
   proven against a local `registry:2` in CI (upload, tag, list, download, chain
   continuation — from the CLI and from the Rust crate). What remains is
   `ghcr.io`'s refusal of anonymous pushes: the installation token, which is also
   what raises the rate limit that keeps breaking `soldr cook`
   (forge-ci/setup-soldr#703). Code is no longer the blocker; a credential is.
3. **Identity derivation.** `identity` must be computed by one shared function
   (`native_cache_identity.py` in obs-studio is the current candidate) or a
   producer will publish under an identity no consumer computes. This is the
   reason the integration surface is setup-soldr and not this CLI: see below.
4. **Retention.** Implemented (`cachelib/retention.py`, `rust/src/retention.rs`)
   and reachable from both front doors — `cachectl.py prune [--all]` and
   `POST /sweep` — dry by default. Eviction is chain-granular: a chain
   unused for 7 days goes, then the newest N chains
   survive per identity, a protected digest keeps its whole chain, and the size cap
   drops whole chains oldest-first. The timer lives with the store
   (`cache_server.py --sweep-interval`), never in a publish path, and a failed
   sweep is logged for the next tick rather than killing the process.

## Components: one model, two deployments

The store's rules (keys, ordered sequences, identity, chains, digests) are the
contract. Two implementations ship them, and they must agree byte-for-byte on
the wire format — the manifest JSON — or a cache written by one is invisible to
the other.

### 1. Rust library (embedded mode)

`cachelib` as a crate, for processes that already own the build: soldr/zccache,
setup-soldr's native helper, a self-hosted runner agent.

- **No daemon, no HTTP, no Python.** A compiler launcher sits in a hot path;
  shelling out to a Python CLI there is not acceptable.
- `Store::open(root)` gives the local store; `store.session(key, identity)`
  restores on entry and publishes on successful exit, in-process.
- **Local-first, remote-opportunistic.** The local filesystem is always usable;
  the registry push/pull happens after a successful build and on a miss. Offline
  is a miss, never an error.
- Same layer semantics: full tree, or delta from the parent (btrfs stream where
  the platform has it, tar+zstd where it does not).

The risk this creates is two implementations drifting, so the conformance
contract is explicit: a shared fixture set of manifests and chains that both
must parse, validate and plan identically (miss/restore decisions included),
checked in CI on both sides.

### 2. Python HTTP server (sessions, replay, sqlite)

For orchestration and for anything that is not in a compile hot path: the
nightly precache, seeding a fresh branch, retention sweeps, and CI clients that
would rather talk to a service than to a registry.

- **Session control.** A session is one build's cache lifecycle:
  `POST /sessions` opens it (repo, ref, sha, run id, job, identity), the client
  restores, publishes layers, and `POST /sessions/{id}/close` seals it. Sessions
  make retries idempotent (re-close is a no-op), make in-flight work visible,
  and give cancellation a name to cancel.
- **Built-in replay.** `POST /sessions/{id}/replay` re-executes a recorded
  session's operations in order against a target store, or in dry-run mode that
  reports the decisions it *would* take. That is how a suspicious cold build is
  diagnosed — you replay the session rather than argue with a log line — and how
  a retention sweep or a store migration is validated before it touches
  anything live.
- **Each session appends to `sqlite.db`.** The database is a log, not a store of
  cache content: manifests in the object store stay authoritative, and the
  database can be rebuilt by replaying. Two tables:

  ```
  session(id, repo, ref, sha, run_id, job, identity, started_at, status)
  event(session_id, ordinal, op, key, seq, digest, bytes, outcome, at)
  ```

  Rules: WAL mode, one writer, and **append-only** — a status change is a new
  event, never an `UPDATE` of an existing row. That keeps replay honest (the
  recorded history is the history) and keeps concurrent readers lock-free.

This is the prototype orchestration plane that `docs/design.md` defers the
"does it need a database" question to (issue #1): the store path stays
distributed, the orchestration path is allowed a local, rebuildable log.

## Access control

A build unpacks what it restores. Whoever can publish to a key can therefore put
code into every later build that reads the key, and a pull request must never be
able to do that to a release.

| Access | Allows |
|---|---|
| `read` | open a session, restore, download the layers, close, replay, `GET /health` |
| `publish` | `read`, and add layers |
| `admin` | everything in the store: `POST /sweep`, `GET /layer-blobs/...`, any route not listed in the code |

Give the tokens out like this:

| Who | Access | Scope |
|---|---|---|
| release runs on `main` | `publish` | the repository's release family only |
| other jobs of our own repositories, including merge queue and same-repository pull requests | at most `read` | the families they need |
| pull requests from forks | none: no token | |
| the operator who runs sweeps | `admin` | the whole store |

The server cannot see what kind of job holds a token. This table is true only if
the secrets are stored that way: keep the publish token in a GitHub environment
that only `main` can use, and never in a repository or organization secret.

### The policy file

`cache_server.py --access-policy FILE` reads a TOML file once at startup:

```toml
[[grant]]
label = "soldr release on main"
access = "publish"
token_sha256 = "<64 hex digits>"
scopes = [{ repo = "forge-ci/soldr", family = "release" }]

[[grant]]
label = "forge jobs"
access = "read"
token_sha256 = "<64 hex digits>"
scopes = [{ repo = "forge-ci/*", family = "*" }]

[[grant]]
label = "operator"
access = "admin"
token_sha256 = "<64 hex digits>"
```

- The file holds digests, so a leaked file gives no access. The digests are not
  salted: use random tokens (`openssl rand -hex 32`), never a chosen password.
  Get the digest with `printf %s "$TOKEN" | sha256sum`.
- `*` stands for a whole name. Partial patterns are refused, and so is a pattern
  for the owner.
- `read` and `publish` need scopes. `admin` covers the whole store and takes none.
- The server does not start if the file is missing, unreadable, malformed,
  writable by group or others, or owned by someone other than root or the
  server's user.
- To add or revoke a token, edit the file and restart the server.

### Rules

- Every route declares its access in the `ROUTES` table. Anything else needs
  `admin`.
- 401 means no valid token. 403 means a valid token without the access or the
  scope.
- A session keeps the access of the token that opened it. One opened by a reader
  never publishes, whoever continues it, and a reader cannot restore in, close or
  otherwise write to a publisher's session.
- `GET /blobs/{digest}` answers a scoped token only if an entry in its scope names
  the digest. Otherwise it says 404, as for a digest that does not exist.
- `GET /layer-blobs/{digest}` has no such check, because the server does not know
  which repository a Rust `LayerStore` blob belongs to. So it needs `admin`.
- `GET /health` shows any reader the store path and the number of keys.

### What the checks do not cover

`CacheClient.fetch` checks the size and SHA-256 of every layer against the
server's answer before the files appear. One bad layer makes the whole restore a
miss. The answer itself is not signed: a digest proves that the bytes are the
ones the manifest names, not that an honest build made them.

| Who | Can | Cannot |
|---|---|---|
| holds a `read` token | read its scope, keep entries there alive by restoring them (24 hours in an open session, 7 days by age), fill the session log | change, replace or delete anything |
| can change only `blobs/` | make restores miss until the next upload | make a verifying client use other bytes |
| can change the manifests, or is the server's user | name any bytes as the newest entry, so choose what later builds unpack | |
| sits on the network path without TLS | the same, by changing the answers, and read the token | |

So keep the store directory writable by the server's user only, and use TLS
outside of loopback. A client that does not verify, such as setup-soldr today, is
open to the second row too.

### Without a policy file

`CACHECTL_TOKEN` alone works as before: one token that can do everything,
deletion included. It cannot be combined with `--access-policy`; the server
refuses to start, so a forgotten variable cannot widen the policy. With neither,
requests are not checked, and the server listens on a loopback address only.

## Upload once, reuse while in use

**A chain lives for 7 days after its last use**, the newest of its identity too.

- A use is a publish, a restore that finds every layer, or a skipped upload (see
  below). Refused requests and misses do not count. With a mirror, neither does a
  restore whose layers have to be fetched from it first.
- The server's clock decides. The last use is the file time of the manifest, so it
  survives the loss of `sqlite.db`, and `cachectl.py prune` sees it too.
- Entries from before the server recorded uses count from its first start, which
  it writes to `.uses-recorded-since` in the store. In a store without that file
  nothing is too old.
- Restores through the Rust library do not count as a use yet. Do not sweep by
  age a store that is only read that way, or pass `max_idle_s: null`.
- The limit applies before the keep count and the size cap. Set it with
  `--sweep-max-idle-days` (timer), `max_idle_s` (`POST /sweep`, `null` = off) or
  `--max-idle-days` (`cachectl.py prune`).
- The server never sweeps a chain that an open session restored in the last 24
  hours, whatever the keep count or the size cap says. `cachectl.py prune` does
  not know the sessions, so with `--apply` it refuses while a server runs on the
  store. That is a file lock: it works on one host, and servers from before this
  version do not take it. Use `POST /sweep` there.

**An upload is skipped when the dependencies did not change.** The publisher
computes a `Fingerprint` from the locked dependencies, the toolchain, the target and the
build settings, and asks `POST /sessions/{id}/present` before it packs anything:

```python
inputs = DependencyInputs(
    cargo_dependencies(lockfile), toolchain, target, (Setting("profile", "release"),))
cache.publish_if_needed(session, Fingerprint.of(inputs), pack)
```

- The answer is yes only if a restore in this session would give exactly that
  content now: same key, same identity, the newest chain, all layers there with
  the right bytes. Anything else, and every error, is a no.
- The server remembers a hash until the file's size, times or inode change. After
  a restart the first question hashes the whole chain, which can outlast the
  client's timeout. That too is a no.
- An upload after such a no repairs the damaged layer or starts a new base.
- A fingerprint is a claim by whoever published. It is as trustworthy as the
  publish tokens of that key.
- Uploads with the same fingerprint at the same time give one entry. The later
  ones are dropped and get a 200 with the first one's sequence and digest. The
  same happens to bytes identical to the newest entry.
- Fingerprints are kept in `sqlite.db`. Without it the next publish uploads again.

## Integration: setup-soldr is the only entry point

Rust projects do not call `cachectl.py`. They do not pin a CLI, template a
shell step, or thread an identity through their workflows. **Integration is
through `forge-ci/setup-soldr`**, which owns the restore-before-build and
save-in-post lifecycle in every repo that already uses it — 15 callsites in
`obs-rust/obs-studio` alone.

The rule that makes this work: anything a workflow author could get wrong is
computed, not passed.

| Concern | Who decides |
|---|---|
| key (`repo`, `family`, `platform`) | setup-soldr, from the event, the runner and the input family |
| `identity` | setup-soldr, from the same native toolchain identity it already captures (`native_cache_identity.py`) |
| restore/publish timing | setup-soldr's existing main/post phases |
| publish permission | the server's access policy, from the job's token |
| retention, chain length, base cuts | the store's policy (`MAX_DELTA_CHAIN`), never a workflow input |

### The API extension

setup-soldr grows one tier alongside the ones it already has (`actions/cache`,
the S3 `s3-bucket` tier), with the same no-credential-means-off rule that makes
`s3-bucket` safe today:

```
- uses: forge-ci/setup-soldr@<sha>
  with:
    # The whole integration. No keys, no identity, no policy.
    fleet-cache: auto            # auto | off   (auto = on when the App is installed)
    fleet-cache-family: app      # the build type; defaults to the job's lane name
    fleet-cache-publish: auto    # auto publishes from any ref that built successfully
```

Why these three and no more:

- **`auto` is the default and it must be the frictionless one.** `auto` restores
  when a compatible entry exists and publishes when the build succeeded, on any
  ref — including `merge_group`. That is the entire point: under GitHub's rules
  a merge-queue run can never fill the Actions cache, so a tier that only
  publishes from master reproduces the bug we are removing.
- **The server decides who publishes**, so `auto` is safe: with a `read` token the
  publish is refused with a 403, which setup-soldr reports as a warning.
- **`fleet-cache-family` is the only thing a human names**, because only a human
  knows that a job is "app" and not "tier2" — and getting it wrong only splits
  keys, it does not break correctness.
- **The identity is never an input.** If a workflow supplied it, producers and
  consumers could disagree and the mismatch would present as a permanent miss
  with no error. setup-soldr computes it from what it already probes.

### What setup-soldr keeps doing

The existing tiers do not move. `save-cache`, `save-cache-remote`, `s3-bucket`,
`cache-preset` and `build-cache` keep their current meanings, and `fleet-cache`
is a fourth tier that no-ops when its App is absent or its inputs are off. A
repo on `s3-bucket` gains nothing and loses nothing until it opts in, which is
what makes the migration reversible.

### Failure semantics

- App unreachable, registry down, or entry absent → restore **misses** and the
  build proceeds cold, exactly as if the tier were off. A cache must never be
  able to fail a build.
- Publish fails → a warning, never a red job.
- An identity mismatch is a miss with a logged reason (the CLI's exit 3), not a
  silent partial restore.
- `fleet-cache: off` is a hard switch, so a repo can leave during an incident
  without a revert.

## Migration

`obs-rust/obs-studio` first, because it has the hardest case (three app platforms,
a 10 GiB-bound cache, and merge-queue runs that are structurally cold):

1. extend setup-soldr with the `fleet-cache` tier (API above), App installed;
2. `macos-build`, `windows-build`, `ubuntu-build` flip to `fleet-cache: auto` —
   the lanes that need it get the store without touching their steps;
3. publish app-build caches for linux-x64, macOS arm64/x86_64, windows x64/arm64
   from master, nightly **and** merge_queue;
4. measure merge-queue wall time and compiler hit counters, not step colours;
5. only then retire the residual setup-soldr cache machinery (`s3-bucket`, the
   undeclared build family), which is also what frees the 10 GiB budget.
