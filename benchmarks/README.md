# Benchmarks

Everything here runs locally: the colima/Docker Linux VM, PostgreSQL and
SeaweedFS (S3) in containers. Every published number comes from a results
file under `results/raw/` and is rendered by `report.py`. The analysis is in
[`docs/benchmarks.md`](../docs/benchmarks.md).

## Suites

| script | what it measures | targets |
|---|---|---|
| `run.sh` | Real developer workloads, write-heavy and in warm/cold read phases, plus synthetic small-file and fio tests. Records per-target accounting: FS daemon CPU and RSS, DB transactions, object requests and bytes, local cache size. | ext4, ZFS, agentfs (FUSE), overlay (experiment B), NBD+ext4 (experiment C), JuiceFS |
| `versioning.sh` | Snapshot, branch, diff, restore, and moving a workspace to a new machine through S3 | agentfs, ZFS (`zfs send/recv` via S3), ext4 (`cp -a`) |
| `cmd/afs-bench` (`afs benchmark`) | Agent workloads through the SDK: checkpoint per turn, branch fan-out and concurrent agents, partial hydration of a large snapshot, metadata scale, chunking/packing/compression configurations | agentfs |

Workloads in `run.sh`:

- **Write phase:**
  - `git clone` of fzf and zustand (local mirrors, full history);
  - copying a Go module cache;
  - `go build` of fzf (cold build cache);
  - `pnpm install` of zustand (offline, from a seeded store, copy import);
  - `tsc --noEmit`;
  - incremental `go build`;
  - `git checkout HEAD~100` and back.
- **Warm phase** (median of `REPS`):
  - `git status`, `git diff`, `find`, `find -printf` (stat all);
  - `rg -uu` over everything;
  - `tsc`;
  - 8 concurrent `rg` over `node_modules`.
- **Cold phase.** Before each workload every cache is dropped:
  - ext4: unmount, then drop kernel caches;
  - ZFS: pool export/import, then drop caches;
  - agentfs and its variants: unmount (publishing a final checkpoint),
    delete the local cache, drop caches, mount again.
- **Synthetic:**
  - create, stat, rename and delete 10k 1 KiB files;
  - fio 1 GiB sequential write, cold and warm sequential read, cold 4K
    random read;
  - 100 random 4 KiB overwrites of the 1 GiB file, plus the incremental
    checkpoint that publishes them.

## Running

```bash
cd deploy
docker compose up -d postgres s3
docker compose --profile server up -d --build afs-server
docker compose exec postgres createdb -U agentfs juicefs     # once, for the JuiceFS baseline
cd ..

# Every agentfs measurement runs in a fresh tenant (one per target), so
# per-tenant dedup can't reuse objects from earlier runs.
benchmarks/bench.sh run.sh TARGETS="ext4 zfs agentfs overlay nbd juicefs"   # ~15 min; first run seeds repos and package stores
benchmarks/bench.sh versioning.sh                                          # ~1 min
benchmarks/bench.sh afs-bench                                              # ~2 min
benchmarks/remote-latency.sh 20ms                                          # simulated S3 latency, agentfs targets

python3 benchmarks/report.py benchmarks/results/raw/2026* > benchmarks/results/report.md
```

`report.py` takes any number of run directories, reports medians across
runs, and puts runs with a non-default label (such as
`simulated-s3-rtt=20ms`) in their own columns.

**Simulated remote object storage.** `remote-latency.sh` adds `tc netem`
delay to the packets afs-server sends to the S3 container, in afs-server's
network namespace with a destination filter. Each S3 request therefore
pays the extra round trip, while PostgreSQL traffic and SeaweedFS's
internal traffic are untouched. These results are labelled *simulated*:
they model latency, not cloud S3 throughput, tail latency or request
limits. JuiceFS is not part of the simulated run: its S3 client runs in the
bench container, which has no `tc`.

Each workload runs under a watchdog (`WORKLOAD_TIMEOUT`, default 900 s),
so a stalled backend fails a row instead of hanging the run.

## Environment caveats

- **One machine.** Everything shares one VM (4 vCPU, 8 GiB, virtio disk on
  an Apple-silicon host): clients, server, PostgreSQL and S3. There is no
  network between client and object storage beyond loopback. Cold-cache
  agentfs numbers are therefore a lower bound on remote-S3 latency. The
  injected-latency runs model it.
- **ext4, ZFS and agentfs's own spool share the VM disk.** ext4 and ZFS run
  on loop devices backed by files on that disk.
- **ZFS uses lz4 compression, atime=off, default recordsize.**
- **JuiceFS** v1.4.2 uses the same PostgreSQL (database `juicefs`) and the
  same S3 server. It has a 20 GiB local cache and default settings, so
  writeback is off: data is uploaded on `close`/`fsync`.
- **SeaweedFS memory** is bounded (`GOMEMLIMIT`, upload limits, leveldb
  index). With defaults it was OOM-killed in the 8 GiB VM, which
  invalidated a run (kept under `results/raw/invalid-s3-oom/`).
- **Not available locally:** cloud S3 latency and throughput, multi-node
  contention, and a real network between client and storage. These are
  marked where they matter.
