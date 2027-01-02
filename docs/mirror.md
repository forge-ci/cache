# Fleet layer mirror

[Soldr #5903](https://github.com/forge-ci/soldr/issues/5903) and
[cache #25](https://github.com/forge-ci/cache/issues/25) cover this opt-in
backend. Keep local NVMe and peer hits first. The existing setup-soldr
[fleet session](https://github.com/forge-ci/setup-soldr/blob/4e8ca709287ad3cb2d95284f3f582596d8de2d06/src/lib/fleet-cache.ts#L293-L341)
sends already compressed archives. The service streams them to local disk,
then mirrors those bytes without recompression. No workflow, runner or
Soldrix seed format changes are required. The runner still exchanges a single
archive with the service. Parallel requests run between the service and object
storage. The separate [artifact handoff](https://github.com/forge-ci/artifacts.forge-ci.com)
keeps its existing live streaming and R2 multipart path.

## Operating contract

Use one Linux service process per dedicated origin prefix and local chunk
directory. Keep all users of that service in one trust domain. `CACHECTL_TOKEN`
permits access to the whole store; an [access policy](design.md#access-control)
limits each token to its repositories and families. Restrict origin writes to this
service, keep both roots private and use TLS at ingress. Do not expose
the backend directly to untrusted workflows. Use a fresh prefix when
changing signing keys or trust domains. Never share a prefix between fleets.

For an authorized test bucket, install boto3 in the server environment,
configure the usual SDK credentials and set AWS_DEFAULT_REGION to the B2
bucket region or auto for R2. Supply CACHECTL_TOKEN or --access-policy separately. Generate a
private 32-byte random HMAC key and store its hexadecimal encoding in a
mode 0600 TOML file outside the checkout. Example configuration follows.

```toml
endpoint = "https://ACCOUNT.r2.cloudflarestorage.com"
bucket = "fleet-cache"
prefix = "isolated-trial/v1"
root = "/var/lib/fleet-mirror"
secret = "REPLACE_WITH_64_HEX_DIGITS"
chunk_size = 4194304
uploads = 8
downloads = 16
memory = 268435456
bandwidth = 0
```

```sh
python -m cachelib.mirror --config "$CONFIG" publish archive.tar.zst
python -m cachelib.mirror --config "$CONFIG" restore "$DIGEST" restored.tar.zst
python cache_server.py --store "$STORE" --db "$DB" --chunk-config "$CONFIG"
```

Use the digest printed by publish for the smoke test. Use separate prefixes
for standalone transfers and service data. Smoke-test publishing twice,
restoring from a fresh local root and comparing the bytes. Run with no
--chunk-config to roll back. Local layers and their chain remain readable.

Two transfers can run at once. Per-direction limits are shared across
requests. A failed chunk halves its window, which recovers additively.
Memory limits in-flight payload bytes per transfer, excluding interpreter,
SDK, filesystem cache and metadata. The optional bandwidth cap paces chunk
starts in bytes per second across both directions, allowing a one-chunk
burst. Zero disables pacing. Use host traffic controls for a hard limit
across processes. Tune for measured CPU, storage and network contention.

Upload overlaps reading and hashing with existence checks and missing-object
PUTs. Repeated chunks have the same SHA-256 key. Concurrent equal writes are
idempotent. After workers finish and the whole digest matches, the final
manifest PUT commits the remote layer. FCM1 encodes magic, chunk size (u32),
length (u64), whole SHA-256 and ordered chunk SHA-256 values in network order,
followed by HMAC-SHA256. Recovery verifies the tag, requested identity,
lengths and hashes before atomic replacement. Completed local chunks survive
a retry. A corrupt remote object requires operator repair or removal before
republishing. A failed remote publish logs a warning and preserves the local
result. Mirroring adds synchronous latency to POST, including retry time.
Measure the client deadline before enabling. A missing remote layer gives a
miss. Protect the local chain manifests and session database separately.
Remote recovery by digest does not rebuild the local index.

## Retention

Stop writers and readers first. Back up local manifests. Use the same
complete fleet store and dedicated prefix. A partial store could mistakenly
expire another user's layers. Run a dry sweep after local retention.

```sh
python -m cachelib.mirror --config "$CONFIG" sweep --store "$STORE"
```

Check the listed remote names before adding --apply. Sweep retains live
digests and manifests younger than one day. It verifies retained manifests,
then deletes expired manifests before unreferenced old chunks. Apply also
clears local chunk copies older than one day. The lock protects cooperating
transfers on that host only. Schedule maintenance and budget for two local
copies plus staging. Set provider lifecycle rules for noncurrent versions
where applicable. Do not expire current chunks independently of manifests.

## Decision and monthly model, 30 December 2026

Start with private direct S3 requests. Trial R2 Standard first for heavy
repeat reads, B2 for low egress. Validate provider compatibility before
production. For 1,000 GB average stored, 1,000 GB of new data monthly and
10,000 GB of **origin** reads, 4 MiB objects imply about 239k PUTs and
2.63M HEAD/GETs plus manifests, assuming large archives and no retries.
With unused request allowances and ignoring storage credits, versions,
taxes, compute and service-to-runner bandwidth, estimate:

| Monthly origin reads | B2 direct | R2 Standard |
|---|---:|---:|
| 1 TB | $6.95 | $15 |
| 10 TB | $76.95 | $15 |

[B2 pricing](https://www.backblaze.com/cloud-storage/pricing) includes 3×
average storage in egress, then $0.01/GB, with free class A/B/C calls.
Eligible partners can waive origin egress. [R2 pricing](https://developers.cloudflare.com/r2/pricing/)
includes 1M class A and 10M class B requests monthly, then $4.50/M and
$0.36/M with billing unit rounding. Standard storage rises to $18.50/TB
for new subscriptions January 1, 2027 and existing ones March 15, 2027.
Local cache hits reduce origin reads. Measure them before purchasing.

Cloudflare's [512 MB cache limit](https://developers.cloudflare.com/cache/concepts/default-cache-behavior/)
on standard plans is separate from proxy upload limits. [Large-file terms](https://www.cloudflare.com/service-specific-terms-application-services/)
and [authenticated response rules](https://developers.cloudflare.com/cache/troubleshooting/investigating-uncached-responses/)
apply. Do not enable public caching of private blobs. Require permission,
edge authorization before every hit and tests for isolation and revocation
before counting CDN savings. No CDN or fleet traffic was routed.

## Evidence

- [Actual mirror with modeled latency](bench/mirror.md) and [whole-object and
  chunk copy benchmarks](bench/summary.md) include CPU, memory and two readers.
  No adjacent pair shared chunks. Avoid promising cross-build savings.
- Local HTTP on a 224,260,488-byte Soldr shim with mirroring off compared
  532e164 to streaming. Five fresh publishes and verified reads gave POST
  p50/p95 1443/1506 → 397/414 ms and GET 384/401 → 224/226 ms. Server peak
  RSS fell from 244384 to 28016 KiB. Median server CPU fell from 919 to
  292 ms for POST and 285 to 19 ms for GET. Run
  `PYTHONPATH=. python docs/bench/servicebench.py FILE` against each checkout
  using the same script with no service token in the benchmark environment.
- Real provider throughput, cache hit rates, concurrent fleet contention and
  end-to-end CI savings remain unmeasured. Require an isolated authorized
  deployment, then compare identical jobs and their full queue wall times.
