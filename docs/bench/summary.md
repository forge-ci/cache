# Local cache transfer microbenchmark

Use `python docs/bench/bench.py PREVIOUS CURRENT --runs 5` on Linux with two nonempty builds from the same family. The script prints one JSON object per configuration. Each stage includes SHA-256 hashing, positional I/O in 512 KiB blocks and thread startup. A digest mismatch fails the run. This is a standalone model on anonymous memory-backed files. It measures local CPU and copy overhead. It does not exercise a deployed provider, service, production client, Dell network or GitHub workflow.

- Publish copies the current file to a fresh simulated origin. Cold reads also fill a fresh per-reader local cache and output. Warm reads populate the existing output from local chunks, transferring zero origin bytes. Cold and warm refer to chunk availability. The OS page cache can be warm throughout.
- Upload and download settings are ceilings. Workers share the cap across both readers. A single object needs only one worker per reader. Cold throughput combines all readers. RSS is the process high-water mark so far, excluding kernel-backed storage. Each trial allocates up to one origin copy and two copies per reader in tmpfs. Provision at least five times the largest file size in free memory. Two clients model concurrent reads on one machine.
- CPU is process CPU time across threads. With five samples the nearest-rank p95 equals the maximum. The Linux workstation was shared and some samples overlapped. Treat these numbers as exploratory. Python 3.13.16 ran on a Threadripper 3990X with 128 logical cores.
- OBS used the Ubuntu 26.04 x86_64 Rust nightly Debian packages from December 17 and 18, 2026 (SHA-256 prefixes 4ff30b4c07c0 and eed470b94f15). Soldr used installed 0.9.69 and 0.9.70 soldr-dylint shims (a9b41fd51b29 and cdd1748aacbb). Soldrix used the saved Dell toolchain timing v409 baseline and candidate binaries (21121a4784c3 and 865eb017c87c). These files are local samples and are not redistributed.

## Findings

All three pairs shared zero fixed-boundary chunks across the two versions at every tested size. Identical repeated restores still avoid all origin payload bytes once cached. Count on reuse of identical artifacts until more builds demonstrate meaningful cross-version overlap.

For a separate compression probe, Zstandard 1.5.7 with `-3 --single-thread` produced 67,473,866 bytes for the Soldrix candidate. Compressing each 4 MiB slice separately with its exact stream size produced 67,868,989 bytes across 70 objects (+0.59%). Comparing the baseline with the candidate yielded zero matching independently compressed chunks. Slicing the compressed stream into 4 MiB pieces likewise found no matches. The raw inputs already showed zero overlap, so this pair cannot isolate any loss of reuse caused by compression.

The two-reader OBS and Soldr samples both favored 96 MB over 4 MiB for median cold completion time. On Soldr, 96 MB cuts cold process CPU from 3,169 to 532 ms for one reader with similar wall time. Avoid choosing a high default worker count on latency alone. A 96 MB transport envelope can fit 22 uncompressed 4 MiB chunks plus framing. Measure range reads, packing and provider request charges before introducing a second storage format.

## Results

Case | Size MB | Workers (up/down) | Readers | Objects | Reused MB | Publish p50/95 ms | Cold p50/95 ms | Warm p50/95 ms | Publish / cold MB/s | CPU ms publish/cold/warm | HWM MiB
---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:
obs whole | 184.67 | 1/1 | 1 | 1 | 0.00 | 286/296 | 433/437 | 220/226 | 646/426 | 283/430/217 | 18.3
obs whole | 184.67 | 8/16 | 2 | 1 | 0.00 | 263/271 | 390/429 | 207/220 | 701/946 | 261/767/408 | 19.3
obs 4 MiB | 184.67 | 1/1 | 1 | 45 | 0.00 | 262/268 | 388/398 | 202/222 | 706/476 | 260/385/201 | 19.3
obs 4 MiB | 184.67 | 8/16 | 1 | 45 | 0.00 | 136/142 | 148/154 | 48/51 | 1356/1248 | 1005/1976/602 | 30.3
obs 4 MiB | 184.67 | 8/16 | 2 | 45 | 0.00 | 147/161 | 260/282 | 83/93 | 1256/1419 | 959/3680/1121 | 30.3
obs 96 MB | 184.67 | 1/1 | 1 | 2 | 0.00 | 280/295 | 426/446 | 228/236 | 660/433 | 277/421/225 | 30.3
obs 96 MB | 184.67 | 8/16 | 1 | 2 | 0.00 | 154/167 | 235/244 | 117/122 | 1197/787 | 294/445/223 | 30.3
obs 96 MB | 184.67 | 8/16 | 2 | 2 | 0.00 | 151/160 | 234/265 | 126/133 | 1223/1578 | 289/870/464 | 30.3
obs 256 MB | 184.67 | 1/1 | 1 | 1 | 0.00 | 284/294 | 427/455 | 222/229 | 651/432 | 281/419/219 | 30.3
obs 256 MB | 184.67 | 8/16 | 2 | 1 | 0.00 | 292/321 | 465/486 | 235/282 | 633/793 | 289/912/453 | 30.3
soldr whole | 224.26 | 1/1 | 1 | 1 | 0.00 | 359/374 | 518/536 | 268/283 | 625/433 | 355/512/265 | 19.2
soldr whole | 224.26 | 8/16 | 2 | 1 | 0.00 | 354/363 | 538/552 | 278/291 | 633/834 | 350/1042/544 | 20.2
soldr 4 MiB | 224.26 | 1/1 | 1 | 54 | 0.00 | 368/394 | 532/614 | 274/296 | 610/421 | 365/529/271 | 20.2
soldr 4 MiB | 224.26 | 8/16 | 1 | 54 | 0.00 | 199/217 | 226/245 | 66/75 | 1127/992 | 1432/3169/833 | 31.2
soldr 4 MiB | 224.26 | 8/16 | 2 | 54 | 0.00 | 186/251 | 479/630 | 114/128 | 1205/937 | 1412/6411/1606 | 31.2
soldr 96 MB | 224.26 | 1/1 | 1 | 3 | 0.00 | 334/365 | 499/516 | 261/266 | 671/450 | 332/494/259 | 32.2
soldr 96 MB | 224.26 | 8/16 | 1 | 3 | 0.00 | 173/206 | 230/232 | 123/136 | 1298/977 | 413/532/287 | 32.2
soldr 96 MB | 224.26 | 8/16 | 2 | 3 | 0.00 | 167/176 | 235/241 | 120/129 | 1342/1906 | 395/1074/548 | 32.2
soldr 256 MB | 224.26 | 1/1 | 1 | 1 | 0.00 | 332/341 | 483/485 | 260/263 | 676/464 | 329/478/258 | 32.2
soldr 256 MB | 224.26 | 8/16 | 2 | 1 | 0.00 | 336/344 | 498/526 | 264/272 | 667/901 | 333/980/522 | 32.2
soldrix whole | 292.62 | 1/1 | 1 | 1 | 0.00 | 428/429 | 637/674 | 340/342 | 684/459 | 424/632/337 | 19.2
soldrix whole | 292.62 | 8/16 | 2 | 1 | 0.00 | 428/433 | 655/662 | 346/348 | 684/893 | 424/1290/683 | 20.2
soldrix 4 MiB | 292.62 | 1/1 | 1 | 70 | 0.00 | 425/426 | 649/665 | 342/343 | 688/451 | 423/644/340 | 20.2
soldrix 4 MiB | 292.62 | 8/16 | 1 | 70 | 0.00 | 221/267 | 263/275 | 89/92 | 1324/1114 | 1693/3599/1179 | 32.2
soldrix 4 MiB | 292.62 | 8/16 | 2 | 70 | 0.00 | 220/230 | 477/483 | 148/156 | 1331/1227 | 1631/7069/2128 | 32.2
soldrix 96 MB | 292.62 | 1/1 | 1 | 4 | 0.00 | 442/454 | 658/668 | 347/379 | 662/445 | 439/653/344 | 32.2
soldrix 96 MB | 292.62 | 8/16 | 1 | 4 | 0.00 | 217/219 | 259/277 | 121/135 | 1349/1129 | 657/783/364 | 32.2
soldrix 96 MB | 292.62 | 8/16 | 2 | 4 | 0.00 | 211/216 | 250/256 | 123/135 | 1390/2341 | 639/1495/727 | 32.2
soldrix 256 MB | 292.62 | 1/1 | 1 | 2 | 0.00 | 453/460 | 683/695 | 348/351 | 645/428 | 450/676/345 | 32.2
soldrix 256 MB | 292.62 | 8/16 | 1 | 2 | 0.00 | 397/425 | 592/629 | 310/317 | 738/494 | 454/674/352 | 32.2
soldrix 256 MB | 292.62 | 8/16 | 2 | 2 | 0.00 | 404/419 | 609/623 | 312/334 | 724/961 | 460/1351/705 | 32.2
