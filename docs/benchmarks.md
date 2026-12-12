# Benchmark results and analysis

All numbers below were measured on the local environment described here;
none are estimates. Raw results are in `benchmarks/results/raw/`, the
generated tables in `benchmarks/results/report.md`, and how to reproduce
them in [`benchmarks/README.md`](../benchmarks/README.md).

## Summary

- **Builds and installs run at local-disk speed** once data is local. Two
  exceptions: `pnpm install` is 1.6× ext4 and the synthetic small-file
  tests are slower (below).
  - agentfs on FUSE matches ext4 within run-to-run noise for `git clone`
    (1.0×), `go build` (0.9×), incremental build (1.0×) and `tsc` (1.0×).
- **Warm metadata walks cost about 5× ext4** (`find` 152 ms vs 31 ms over
  17.7k files). That's FUSE overhead, not storage: everything is in the
  kernel and daemon caches. `git status` is 8 ms vs 5 ms.
- **A cold attach is useful in well under a second.**
  - A brand-new client with an empty cache runs `git status` on the
    318 MiB, 17.7k-file workspace in 189 ms, fetching 14.5 MiB (4.6%).
  - `find` over the whole tree fetches only metadata: 4.4 MiB in 8
    requests.
  - ext4 and ZFS take 19–36 ms here, but they already have the data
    locally. Moving a ZFS workspace to a new machine first needs a full
    `zfs recv` (see versioning results).
- **Publishing is incremental.**
  - A typical checkpoint at unmount takes 55 ms.
  - Publishing a fresh 1 GiB file takes 11.2 s (about 92 MiB/s): chunk,
    compress, hash and upload to the local S3 in 8 MiB packs.
- **Per-operation small-file costs are the main gap.**
  - Creating 10k files: 2.8× ext4. Deleting them: 13.4×. `git checkout`
    of 100 commits: 3.9×.
  - The engine itself does 10k create+write+unlink in 15 ms (Go benchmark
    `BenchmarkSmallFiles`, run on the macOS host, not the VM). So the cost
    is the kernel↔daemon FUSE round trips, several per file.
- **Experiments B and C:**
  - The overlay and NBD variants run builds and small-file operations at
    ext4 speed, because writes go to a local kernel filesystem.
  - They pay elsewhere. Overlay copies up whole files (100 random 4 KiB
    writes into a 1 GiB file take 5.4 s, against 56 ms on agentfs).
    NBD's cold random 4 KiB reads hit 1.8k IOPS, because each miss
    fetches a 256 KiB block.
  - Both lose path-level operations: diff, file API, search.
- **JuiceFS** ran in the same configuration as agentfs: PostgreSQL metadata,
  the same S3, defaults. It was 3–240× slower than ext4 on the developer
  workloads.
  - This measures JuiceFS with PostgreSQL metadata in this VM. JuiceFS
    recommends Redis or TiKV for metadata-heavy workloads, and it was not
    tuned here (single run, no writeback).

## Developer workloads (`run.sh`)

Workspace: fzf (Go) and zustand (TypeScript) cloned with full history, the
fzf module cache, the zustand `node_modules`, and build outputs: 17,682
files, 318 MiB. Ratios are against ext4. The complete tables, with
accounting, are in
[`benchmarks/results/report.md`](../benchmarks/results/report.md).

### Write phase (median of 3 runs; JuiceFS 1 run)

| workload | ext4 | ZFS | agentfs | B: overlay | C: NBD | JuiceFS |
|---|---:|---:|---:|---:|---:|---:|
| git clone (2 repos) | 1.38 s | 951 ms | 1.32 s | 919 ms | 1.35 s | 2.85 s |
| copy Go module cache | 428 ms | 338 ms | 569 ms | 256 ms | 409 ms | 8.18 s |
| go build (cold build cache) | 5.68 s | 5.18 s | 5.13 s | 5.71 s | 5.59 s | 9.41 s |
| pnpm install (offline, copy) | 2.28 s | 2.14 s | 3.57 s | 2.04 s | 2.30 s | 48.28 s |
| incremental go build | 1.01 s | 983 ms | 984 ms | 1.40 s | 960 ms | 2.19 s |
| create 10k 1 KiB files | 869 ms | 954 ms | 2.46 s | 858 ms | 864 ms | 20.68 s |
| delete 10k files | 52 ms | 112 ms | 699 ms | 85 ms | 50 ms | 12.30 s |
| rename 10k files | 4.57 s | 4.59 s | 5.54 s | 5.69 s | 4.71 s | 14.64 s |
| git checkout HEAD~100 and back | 19 ms | 25 ms | 74 ms | 29 ms | 18 ms | 618 ms |
| 100 random 4 KiB writes into a 1 GiB file | 51 ms | 44 ms | 56 ms | 5.44 s | 56 ms | 474 ms |

The write phase is a single sample per run, and the medians still move
between runs. ext4 `git clone` measured 0.83–1.76 s and `pnpm install` 1.31–4.72 s
across all runs, including discarded ones. Treat
differences under about 30% here as noise.

### Warm caches (median of 9: 3 repetitions × 3 runs)

| workload | ext4 | ZFS | agentfs | B: overlay | C: NBD | JuiceFS |
|---|---:|---:|---:|---:|---:|---:|
| git status | 5 ms | 6 ms | 8 ms | 7 ms | 5 ms | 146 ms |
| git diff | 21 ms | 20 ms | 25 ms | 23 ms | 22 ms | 151 ms |
| find (17.7k files) | 31 ms | 62 ms | 152 ms | 39 ms | 29 ms | 3.23 s |
| find -printf (stat all) | 46 ms | 74 ms | 215 ms | 60 ms | 44 ms | 4.25 s |
| rg over everything | 84 ms | 125 ms | 236 ms | 107 ms | 69 ms | 3.75 s |
| tsc --noEmit | 1.80 s | 1.71 s | 1.76 s | 2.01 s | 1.70 s | 2.67 s |
| stat 10k small files | 12 ms | 19 ms | 56 ms | 17 ms | 12 ms | 1.57 s |
| 8 concurrent rg | 423 ms | 590 ms | 847 ms | 693 ms | 356 ms | 33.03 s |

### Cold caches (median of 3 runs; JuiceFS 1 run)

Before each row: unmount, delete the client cache, drop kernel caches,
mount again. For agentfs every byte comes from object storage through
afs-server.

| workload | ext4 | ZFS | agentfs | fetched by agentfs | B: overlay | C: NBD | JuiceFS |
|---|---:|---:|---:|---:|---:|---:|---:|
| git status | 36 ms | 19 ms | 189 ms | 14.5 MiB / 16 req | 296 ms | 180 ms | 269 ms |
| find | 251 ms | 282 ms | 631 ms | 4.4 MiB / 8 req | 729 ms | 391 ms | 3.24 s |
| stat all | 283 ms | 382 ms | 620 ms | 4.4 MiB / 8 req | 1.33 s | 415 ms | 4.19 s |
| rg over everything | 784 ms | 543 ms | 1.08 s | 66.4 MiB / 89 req | 1.21 s | 1.15 s | 7.88 s |
| read all of node_modules | 1.12 s | 1.58 s | 2.09 s | 46.5 MiB / 69 req | 2.56 s | 2.27 s | 20.66 s |
| tsc | 1.98 s | 2.01 s | 2.04 s | 18.9 MiB / 23 req | 2.15 s | 2.28 s | 3.08 s |
| go build (build cache present) | 223 ms | 181 ms | 407 ms | 37.3 MiB / 55 req | 451 ms | 411 ms | 1.08 s |

**Request counts are low because of packing and compression.** Reading all
of `node_modules` (14,983 files, 155 MiB) fetches 46.5 MiB in 69 requests. Small files are packed into 8 MiB
packs and read in 1 MiB segments, so a directory's files usually arrive
together.

### fio, 1 GiB file (median of 3 runs; JuiceFS 1 run)

| test | ext4 | ZFS | agentfs | B: overlay | C: NBD | JuiceFS |
|---|---:|---:|---:|---:|---:|---:|
| sequential write 1 MiB (MiB/s) | 449 | 303 | 672 | 436 | 736 | 153 |
| sequential read, cold (MiB/s) | 1031 | 663 | 179 | 193 | 125 | 204 |
| sequential read, warm (MiB/s) | 1623 | 2516 | 904 | 1084 | 569 | 515 |
| random read 4 KiB, 15 s from a cold start (IOPS) | 19,981 | 111,811 | 9,431 | 8,165 | 1,854 | 7,892 |
| random read 4 KiB, p99 | 93 µs | 29 µs | 196 µs | 578 µs | 5.6 ms | 514 µs |

- **The agentfs write number is local.** It measures writes into the client
  spool, with `fsync` at the end. In checkpointed mode `fsync` does not
  reach object storage. Durability comes at the checkpoint, which for this
  file took 11.2 s.
- **Cold reads use one sequential stream.** A cold agentfs read of 1 GiB
  runs at 179 MiB/s: each 1 MiB chunk is fetched through afs-server, with
  read-ahead. JuiceFS is about the same, 204 MiB/s. Both are far below the
  local disk. NBD is slower again (125 MiB/s): the kernel's block-device
  read-ahead issues small requests, each of which waits on a 256 KiB block
  fetch.
- **Cold random reads warm up during the 15 s run.** Each test starts with
  empty caches and reads at random for 15 s, so the IOPS figure mixes
  misses and later hits. NBD stays low because every miss fetches a
  256 KiB block for a 4 KiB read.
- **"Cold" local disk is not a cold physical disk.** ext4 and ZFS sit on
  loop devices backed by files on the VM disk, which macOS caches in host
  memory. Their cold numbers reflect the VM↔host virtio path, not an SSD.
  This favours the local baselines. Remote S3 would make the agentfs cold
  numbers worse: see the simulated-latency run.
- **Sequential read numbers come from the timed rows** (1 GiB ÷ seconds).
  Runs before this correction wrote the cold and warm fio JSON to the same
  file, so the JSON-derived "read" figure was the warm read.

### Resources for a whole run (median of 3 runs)

| | agentfs | B: overlay | C: NBD | JuiceFS (1 run) |
|---|---:|---:|---:|---:|
| FS daemon CPU (s) | 30.8 | 22.4 | 19.9 | 265.3 |
| FS daemon peak RSS | 610 MiB | 282 MiB | 580 MiB | 427 MiB |
| PostgreSQL transactions (afs-server) | 113 | 101 | 133 | – |
| object-store requests | 3,197 | 3,097 | 12,777 | – |
| object bytes read / written | 2.2 / 1.2 GiB | 2.2 / 1.1 GiB | 2.2 / 1.1 GiB | – |
| local cache at end | 1.0 GiB | 1.0 GiB | 1.0 GiB | 192 MiB |

**Metadata-database load is per publish, not per file operation.** A run
creates, renames and deletes tens of thousands of files, but costs about
110 PostgreSQL transactions: leases, heartbeats, one per checkpoint, mount
registration. File-level metadata lives in content-addressed objects.

**NBD makes 4× as many object requests.** Its fixed 256 KiB blocks are
too large to pack, so each is its own object.

## Versioning operations (`versioning.sh`, median of 3 runs)

The same standard workspace (17,663 files, 313 MiB) on agentfs, on a ZFS
dataset, and as plain directory copies on ext4. Each run uses a fresh
tenant.

| operation | ZFS | agentfs | ext4 copy |
|---|---:|---:|---:|
| snapshot (p50 of 10) | 5 ms | 5 ms | 649 ms (`cp -a`) |
| create a branch / clone (p50 of 50) | 7 ms (p99 15 ms) | 4 ms (p99 8 ms) | 981 ms (`cp -a`) |
| 50 branches, total | 391 ms | 245 ms | – |
| diff after editing 10 files | 12 ms | 16 ms | 1.17 s (`diff -rq`) |
| restore to a snapshot | 180 ms (`rollback`) | 12 ms | – |
| publish everything to S3 | 2.54 s, 374 MiB (`zfs send` + PUT) | 2.22 s, 109 MiB (first checkpoint) | – |
| publish 10 edited files to S3 | 15 ms, 40 KiB (incremental send + PUT) | 27 ms, 5.6 KiB (checkpoint) | – |
| **new machine: usable workspace** | **1.36 s**, 374 MiB transferred (GET + `zfs recv` + `git status`) | **230 ms**, 9.5 MiB transferred (cold attach + `git status`) | – |

- **Snapshots and branches are O(1) on both systems** and independent of
  workspace size. agentfs times include starting the CLI process and an RPC
  to afs-server, which does one PostgreSQL transaction.
  - An agentfs snapshot captures the branch's **published** head. To
    include a mount's unpublished changes, checkpoint first; the 10-file
    incremental checkpoint above took 27 ms.
  - A ZFS snapshot captures the dataset immediately.
- **agentfs uploads 3.4× fewer bytes** for the initial publish: content
  chunks are zstd-compressed and deduplicated. `zfs send` without `-c` sends
  decompressed records.
- **Moving a workspace to another machine:**
  - ZFS must transfer the whole stream (374 MiB) before anything is usable.
  - agentfs transfers what `git status` touches: 9.5 MiB, 2.5% of the ZFS
    stream.
  - Locally both transfers ride a loopback network. Over a real link the
    gap widens with size. At 1 Gbit/s (about 119 MiB/s), 374 MiB needs at
    least 3.1 s on the wire, against 0.08 s for 9.5 MiB. That is arithmetic
    from the measured byte counts, not a measurement.
  - An incremental `zfs recv` would need the previous snapshot already on
    the new machine. agentfs needs nothing locally.


## Simulated remote S3 latency (`remote-latency.sh`, +20 ms per S3 round trip)

**Simulated, not measured against cloud S3.** `tc netem` delays every
packet afs-server sends to SeaweedFS by 20 ms (measured RTT 20.3–21.8 ms).
PostgreSQL traffic and SeaweedFS's internal traffic are not delayed. One
run per target, in fresh tenants, agentfs variants only (JuiceFS's S3
client runs where `tc` isn't available).

| cold workload | agentfs, local S3 | agentfs, +20 ms | B: overlay, +20 ms | C: NBD, +20 ms | ext4 |
|---|---:|---:|---:|---:|---:|
| git status | 189 ms | 625 ms | 541 ms | 625 ms | 36 ms |
| find | 631 ms | 753 ms | 842 ms | 465 ms | 251 ms |
| stat all | 620 ms | 743 ms | 1.52 s | 479 ms | 283 ms |
| rg over everything | 1.08 s | 1.78 s | 1.66 s | 1.42 s | 784 ms |
| read all of node_modules | 2.09 s | 5.01 s | 4.32 s | 3.67 s | 1.12 s |
| tsc | 2.04 s | 2.73 s | 2.81 s | 2.79 s | 1.98 s |
| go build (cache present) | 407 ms | 1.28 s | 1.19 s | 1.42 s | 223 ms |
| fio sequential read, cold (MiB/s) | 179 | 94 | 109 | 17 | 1031 |
| fio 4 KiB random read from cold (IOPS) | 9,431 | 36 | 40 | 35 | 19,981 |

- **A cold `git status` costs about 22 round trips.** It went from 189 to
  625 ms, about 22 serial round trips at 20 ms. `git status` walks the
  index and stats files directory by directory, and each uncached
  directory or pack segment is a dependent request.
- **Metadata-only walks barely change.** `find` and `stat` went up by 20%:
  4.4 MiB of metadata arrives in 8 requests, because directory nodes are
  packed.
- **Read-heavy cold workloads are 1.3–3× slower,** depending on how much
  data they pull and how much of it the read-ahead overlaps.
- **Cold random reads become latency-bound** at about 1/RTT per thread:
  36 IOPS, p99 71 ms. Random access to data that isn't cached needs
  prefetching (`afs prewarm`) or a local copy.
- **Local-only rows got slower too, which is noise, not latency.** These
  include the write phase and warm reads: overlay's sequential write fell
  from 436 to 214 MiB/s, although overlay writes never touch S3. This run
  is one sample per target, taken right after a SeaweedFS vacuum that
  compacted 13.5 GB. Treat differences under about 2× in rows that don't
  read from S3 as noise.

## Agent workloads (`afs-bench`, through the Go SDK, one run, fresh tenant)

Raw: `benchmarks/results/raw/afs-bench-20261212-114818.jsonl`. Datasets are
generated deterministically. "Source tree" means text files of 200 B to
tens of KiB, 10% of them shared boilerplate.

### Checkpoint per agent turn

50 turns on a 20,000-file tree, each editing 1–5 files and then
checkpointing:

| checkpoint p50 | p95 | max | new objects per turn | stored per turn |
|---:|---:|---:|---:|---:|
| 5.9 ms | 11.4 ms | 18.9 ms | 9.4 | 21.3 KiB |

**A checkpoint costs in proportion to the change, not the tree.** It
rewrites the edited files' chunks and the directories on their paths
(about 9 objects), then makes one PostgreSQL transaction.

### Branch fan-out and concurrent agents

- **500 branches** from one snapshot of a 20,000-file tree: 278 ms in total.
  - Per branch: p50 0.5 ms, p99 1.4 ms (SDK → RPC → PostgreSQL insert).
  - Physical storage growth: **0 bytes**.

| concurrent agents (one branch each, same server) | wall time | attach p50 / p99 | checkpoint p50 / p99 |
|---:|---:|---:|---:|
| 1 | 21 ms | 4 / 4 ms | 5 / 5 ms |
| 8 | 83 ms | 27 / 34 ms | 31 / 33 ms |
| 32 | 194 ms | 83 / 123 ms | 55 / 88 ms |

- **At 32 concurrent agents, latency grows roughly linearly** while total
  wall time stays under 200 ms. The 4 vCPUs are shared by 32 clients, the
  server, PostgreSQL and S3.
- **This does not tell you how a multi-node deployment behaves.**

### Partial hydration of a large snapshot

A 1.1 GiB snapshot: 1,024 random 1 MiB blobs plus a 20,000-file source tree.
Every row starts a fresh client with an empty cache.

| case | time | fetched | requests | fraction of snapshot | read amplification |
|---|---:|---:|---:|---:|---:|
| attach (open the snapshot) | 13 ms | 195 B | 1 | 0.00002% | – |
| walk all metadata (21,024 files) | 173 ms | 4.6 MiB | 6 | 0.42% | – |
| read 0.1% of the blobs | 33 ms | 2.6 MiB | 4 | 0.24% | 2.60× |
| read 1% of the blobs | 89 ms | 11.6 MiB | 14 | 1.05% | 1.16× |
| read 10% of the blobs | 900 ms | 105 MiB | 121 | 9.5% | 1.03× |

- **Attach cost doesn't depend on snapshot size**: one root object.
- **Reading data costs what it touches.** The 2.6× amplification at 0.1%
  (one blob) is the directory metadata on its path plus the 1 MiB segment
  granularity. It falls toward 1× as more data is read.

### Metadata scale

Commit, diff and attach as the file count grows. "Edit" changes 10 files
in one subdirectory.

| files | initial commit | edit 10 files: commit / directories rewritten | diff: time (changes / dirs compared / dirs skipped by hash) | cold attach | snapshot |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 108 ms | 7 ms / 22 | 12 ms (10 / 22 / 230) | 8 ms | 2 ms |
| 10,000 | 429 ms | 13 ms / 22 | 35 ms (10 / 22 / 280) | 5 ms | 1 ms |
| 100,000 | 3.68 s | 13 ms / 22 | 90 ms (10 / 22 / 280) | 6 ms | 2 ms |

- **Incremental commits and snapshots are flat in file count.** Diff grows
  slowly because unchanged subtrees are skipped by hash.
- **The initial commit is linear in file count.** It is a one-time cost
  per workspace, and imports take it.
- **This test does not cover large single directories.** A directory is
  one object, so the 10 edits rewrite 22 small directories here. The
  per-directory cost of a 100k-entry directory is a known limitation (see
  production-readiness.md).

### Chunking, packing and compression

Each configuration gets its own dataset of the same shape: a 5,000-file
source tree (20.8 MiB) plus one 128 MiB random file, 148.8 MiB in total.
Separate data avoids cross-configuration dedup. Version 2 inserts 100
bytes into the middle of the big file and edits 1% of the small files.
"Cold read" is a fresh client reading everything.

| configuration | v1 commit | v1 PUT requests | v1 stored | v2 new data stored | cold read all | cold requests |
|---|---:|---:|---:|---:|---:|---:|
| fixed 1 MiB chunks | 1.98 s | 130 | 134.2 MiB | **65.3 MiB** | 464 ms | 137 |
| fixed 4 MiB | 1.47 s | 34 | 134.3 MiB | **65.3 MiB** | 573 ms | 41 |
| FastCDC 256 KiB | 1.56 s | 383 | 134.2 MiB | 1.6 MiB | 1.49 s | 399 |
| **FastCDC 1 MiB (default)** | 1.59 s | 111 | 134.1 MiB | 2.5 MiB | **427 ms** | 118 |
| FastCDC 4 MiB | 1.13 s | 30 | 134.2 MiB | 5.4 MiB | 569 ms | 36 |
| FastCDC 1 MiB, **no packing** | 4.71 s | 5,188 | 134.0 MiB | 2.4 MiB | 2.10 s | 5,193 |
| FastCDC 1 MiB, **no compression** | 2.12 s | 120 | 146.8 MiB | 4.1 MiB | 808 ms | 139 |
| FastCDC 1 MiB, **no inlining** | 2.19 s | 117 | 134.1 MiB | 2.0 MiB | 1.50 s | 123 |

- **Content-defined chunking is what makes edits cheap.** Inserting 100
  bytes shifts every later byte, so fixed-size chunking re-stores half the
  file (65 MiB). FastCDC re-stores 2.5 MiB: the chunks around the insert
  and the edited small files. Smaller CDC chunks dedup better (1.6 MiB at
  256 KiB) but read slower: chunks whose stored size is over the 256 KiB pack threshold are
  individual objects, so 399 requests.
- **Packing is the largest single factor for small files.**
  - Without it, each small file is its own PUT and GET.
  - Commit takes 3× longer (4.71 s vs 1.59 s).
  - A cold read of everything takes 4.9× longer (2.10 s vs 427 ms),
    with 44× more requests.
  - Against cloud S3, with per-request latency and per-request pricing,
    the gap would be larger.
- **Compression only shows on the text.** zstd saves 12.7 MiB of the
  20.8 MiB source tree (the random file is incompressible), about 2.6×
  on the text. Without compression the cold read was also slower here
  (808 ms vs 427 ms): more bytes through afs-server.
- **Inlining** stores files up to 2 KiB inside their directory entry, and
  it matters for cold reads. Without it, reading the tree takes 3.5× longer
  (1.50 s vs 427 ms) at a similar request count. Each small file becomes a
  separate object lookup, cache entry and verification, instead of
  arriving with its directory.



## Environment

| | |
|---|---|
| Host | Apple M2 laptop (8 cores) running colima |
| VM | Ubuntu 24.04, Linux 6.8, aarch64, 4 vCPU, 8 GiB RAM, virtio disk |
| Containers | client (bench), afs-server, PostgreSQL 17, SeaweedFS (S3 API), all in the same VM |
| Network | Docker bridge inside one VM: S3 round trips are sub-millisecond |
| ext4, ZFS | on loop devices backed by files on the VM disk; ZFS 2.2 with lz4, `atime=off` |
| agentfs | FUSE (go-fuse 2.12.1), defaults: FastCDC 1 MiB average chunks, 2 KiB inline limit, 256 KiB pack threshold (8 MiB packs), zstd, 1 h kernel entry/attr TTL, 64 MiB memory object cache, local disk cache |
| JuiceFS | 1.4.2, metadata in the same PostgreSQL, data in the same SeaweedFS, 20 GiB local cache, defaults (no writeback) |

**Not measured here (unavailable locally):** real cloud S3 latency and
throughput, a network between client and storage, multi-node contention,
multi-hour soak behaviour. Where an answer depends on them it says so. The
`simulated-s3-rtt` runs add network delay to the S3 container with `tc
netem`; they model latency only, not cloud throughput limits or tail
behaviour, and are labelled as simulated everywhere.

## Method

- **Write phase:** each workload runs once per round. Three rounds per
  target, each in a fresh tenant; tables show the median of the three.
- **Warm phase:** median of three repetitions per round, then the median
  across rounds.
- **Cold phase:** before every workload, all caches are dropped. For
  agentfs this means unmounting (which publishes a checkpoint), deleting
  the local cache directory, dropping kernel caches and mounting again, so
  every byte read comes from object storage through afs-server.
- **Accounting:** FS daemon CPU and peak RSS come from `/proc` just before
  each unmount (summed CPU, maximum RSS). Database transactions and
  object-store requests and bytes are deltas of afs-server's counters, so
  they cover the agentfs targets only.

## Corrections made during the benchmark work

Several runs were discarded. They are kept under `benchmarks/results/raw/`
with a README explaining why, and nothing below uses them.

| run | problem | effect | fix |
|---|---|---|---|
| pass 1 (`superseded-pass1-065505`) | Kernel directory cache disabled for FUSE readdir; every `close` sent a FLUSH | agentfs warm `find` 469 ms, `rg` 668 ms | `FOPEN_CACHE_DIR` and FLUSH → ENOSYS. Warm `find` fell to about 150 ms, `rg` to about 230 ms |
| pass 2 (`superseded-pass2-070541`) | Accounting picked the JuiceFS supervisor process, not the worker; overlay workspace size measured with `du -x` (skips lower-layer files) | wrong JuiceFS CPU/RSS, overlay size 0 | measure the largest-RSS JuiceFS process; sum apparent sizes with `find` |
| pass 2 and 3 | All targets shared one tenant, and runs shared it with earlier runs; fio reused one buffer for every block | agentfs, overlay and NBD deduplicated against objects from earlier runs and against fio's repeated blocks: lower bytes written, faster publishes, inflated NBD cold random reads (12,460 IOPS against 529 measured cleanly) | fresh tenant **per target** (`benchmarks/bench.sh`), `fio --refill_buffers` |
| pass 3 JuiceFS (`invalid-juicefs-071944`) | SeaweedFS ran out of volume slots (one collection per bucket); S3 returned HTTP 500 and JuiceFS retried each write for 5 minutes, stalling the run for about 8 hours | no valid JuiceFS rows | fixed volume limit, stale buckets removed, per-workload watchdog (15 min) |
| pass 4 overlay (`superseded-161052-overlay`) | ran after agentfs in the same tenant | publish cost deduplicated | per-target tenants (above) |

The change from pass 2 to the final runs also includes three engine and
mount changes made after profiling:

- small files are buffered in memory until 256 KiB, instead of each getting
  a spool file;
- kernel attribute and entry TTL raised from 30 s to 1 h (safe: a mount is
  its branch's only writer, or is immutable);
- the daemon's memory object cache reduced from 256 MiB to 64 MiB, since the
  kernel page cache already holds file data.
