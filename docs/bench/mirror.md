# Local mirror results with modeled object latency

The 4 MiB layout with 8 upload and 16 download slots cut median cold restore time by 3.6–3.9× relative to serial 4 MiB transfers in this local model. Median publish improved by 4.6–6.0×. The 96 MB configuration sometimes matched publish time and used far fewer requests, but raised restore latency and peak memory for all three samples. Keep 4 MiB for initial trials. The relative cost of real network bandwidth, requests and latency still needs measurement.

## Method

Run `TMPDIR=/dev/shm PYTHONPATH=. python docs/bench/mirror_bench.py FILE` in the cache checkout on Linux. For the concurrent-reader experiment run `docs/bench/race.py` the same way. Each file needs enough tmpfs space for the local cache and staging outputs. We ran the three files concurrently on a shared Threadripper 3990X Linux host with Python 3.13.16.

The benchmark exercises Mirror against the test suite's in-memory Bucket, adding 20 ms to each has, put and get. There is no network bandwidth cap, HTTP overhead, paid traffic or live CI measurement. Each configuration runs in a separate child with five fresh buckets and cache roots. Cold restore fills an empty CAS. Warm restore reuses that CAS, fetching only the authenticated manifest and zero chunk bytes. Both include reassembly and integrity checks. CPU is median process time. Peak RSS includes all bytes stored by the fake origin, excluding tmpfs disk usage. Worker settings are upper bounds subject to the 256 MiB buffer budget. At 96 MB at most two workers can buffer chunks per job. At 256 MB only one can.

The OBS input is the December 18, 2026 Rust Ubuntu 26.04 x86_64 nightly Debian package, Soldr is the installed 0.9.70 soldr-dylint shim, and Soldrix is a saved v409 Dell toolchain timing candidate binary. SHA-256 prefixes are eed470b94f15, cdd1748aacbb and 865eb017c87c respectively. These local inputs are not redistributed.

For two simultaneous OBS cold readers sharing one mirror and distinct destinations, five runs each used just 45 chunk GETs and two manifest GETs. Median completion for both readers was 375 ms, maximum 399 ms and median CPU time 1,248 ms.

Publish, cold and warm times below are p50/p95 in milliseconds. With five samples the nearest-rank p95 is the maximum. Throughput uses median time and decimal MB. Cold GET count includes the manifest. A new publish used one HEAD and one PUT per chunk and one manifest PUT.

Case | Size MB | Chunk | Up/down | Cold GETs | Publish ms | Cold ms | Warm ms | Publish/cold MB/s | CPU publish/cold/warm ms | Peak MiB
---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:
obs | 184.67 | 4 MiB | 1/1 | 46 | 2253/2418 | 1283/1370 | 387/424 | 82/144 | 422/738/539 | 202.8
obs | 184.67 | 4 MiB | 8/16 | 46 | 374/470 | 359/374 | 380/394 | 494/515 | 311/659/596 | 260.8
obs | 184.67 | 96 MB | 8/16 | 3 | 463/470 | 474/488 | 544/560 | 399/390 | 400/560/678 | 373.6
obs | 184.67 | 96 MB | 1/1 | 3 | 513/523 | 477/487 | 553/591 | 360/387 | 405/549/658 | 289.7
obs | 184.67 | 256 MB | 8/16 | 2 | 467/479 | 585/655 | 674/691 | 396/316 | 403/540/648 | 372.7
soldr | 224.26 | 4 MiB | 1/1 | 55 | 2718/2835 | 1543/1595 | 460/476 | 83/145 | 525/847/643 | 237.7
soldr | 224.26 | 4 MiB | 8/16 | 55 | 587/591 | 423/464 | 448/460 | 382/530 | 501/792/685 | 297.7
soldr | 224.26 | 96 MB | 8/16 | 4 | 561/572 | 546/570 | 626/639 | 400/411 | 494/688/803 | 443.5
soldr | 224.26 | 96 MB | 1/1 | 4 | 640/650 | 535/588 | 606/614 | 351/419 | 494/668/757 | 354.0
soldr | 224.26 | 256 MB | 8/16 | 2 | 560/568 | 742/804 | 823/847 | 401/302 | 494/693/794 | 447.4
soldrix | 292.62 | 4 MiB | 1/1 | 71 | 3618/3762 | 2050/2078 | 589/600 | 81/143 | 782/1113/832 | 305.3
soldrix | 292.62 | 4 MiB | 8/16 | 71 | 699/715 | 532/546 | 582/608 | 419/550 | 632/1029/924 | 360.4
soldrix | 292.62 | 96 MB | 8/16 | 5 | 696/697 | 654/677 | 755/761 | 420/447 | 631/879/1035 | 485.8
soldrix | 292.62 | 96 MB | 1/1 | 5 | 822/847 | 665/810 | 773/789 | 356/440 | 637/897/1049 | 392.0
soldrix | 292.62 | 256 MB | 8/16 | 3 | 745/767 | 857/873 | 1003/1016 | 393/341 | 634/857/1030 | 543.5
