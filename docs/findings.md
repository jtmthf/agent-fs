# Findings: answers to the spike's questions (spec §24)

Every number here was measured on one machine: a 4 vCPU / 8 GiB Linux VM
running the client, afs-server, PostgreSQL and SeaweedFS. Details are in
[benchmarks.md](benchmarks.md). Where an answer depends on things this
environment cannot show (cloud S3, a real network, many nodes), it says so.
The `simulated-s3-rtt=20ms` results add 20 ms to every S3 round trip with
`tc netem`. They model latency only, and are labelled simulated wherever
they appear.

## 1. Can an object-backed filesystem achieve acceptable performance for coding agent workloads?

**Yes, once data is local, and it gets there quickly.** With local caches
warm, the agentfs FUSE mount matched ext4 on the real workloads:

| workload | agentfs vs ext4 |
|---|---:|
| `git clone` | 1.0× |
| `go build` | 0.9× |
| incremental build | 1.0× |
| `tsc` | 1.0× |
| warm `git status` | 8 ms vs 5 ms |
| `pnpm install` | 1.6× |

**Where it is slower:**

- **Metadata-heavy walks:** warm `find` and `stat` are about 5× ext4 (150–
  215 ms over 17.7k files). This is FUSE overhead, since all metadata is
  already cached.
- **Per-file create and delete:** 10k-file create is 2.8× ext4, delete is
  13×, `git checkout` across 100 commits is 3.9×. The engine performs the
  same 10k-file workload in 15 ms, so this is kernel↔daemon round trips.
- **Cold reads:** these depend on object-store latency.
  - On local S3, a cold `git status` takes 189 ms and fetches 14.5 MiB of
    the 313 MiB workspace.
  - Reading all of `node_modules` cold takes 2.1 s, against 1.1 s on ext4.
  - With 20 ms added to every S3 round trip (simulated), cold `git
    status` takes 625 ms, cold `go build` (cache present) 1.28 s, and
    reading all of `node_modules` 5.0 s. Workloads that read data they
    haven't touched before are latency-bound, so the first minute of an
    agent session on a new machine is where object storage shows.

None of these block an agent: builds, tests and type checks run at
local speed. The slow paths are bulk metadata walks and deleting
thousands of files, which matter for tools like `pnpm` and `git checkout`
of large changes, and could be improved with FUSE passthrough, readdirplus
tuning or a local overlay (see 12).

## 2. How much local caching is required?

**Roughly the working set of a task, and much less than the workspace.**

- In the acceptance scenario, `git status` plus running the built binary
  fetched 12.4 MB of a 36.3 MB tree (34%; `tests/acceptance/results/acceptance-20261212-121151.log`).
- In the developer workload:

  | cold workload | fetched |
  |---|---:|
  | `find` / stat of everything | 4.4 MiB (metadata only) |
  | `git status` | 14.5 MiB |
  | `tsc` | 18.9 MiB |
  | a cached `go build` | 37.3 MiB |
  | `rg` over every byte of the 313 MiB workspace | 66.4 MiB (compressed) |

- On a 1.1 GiB synthetic snapshot:
  - attach fetched 195 bytes;
  - a full metadata walk fetched 4.6 MiB (0.4%);
  - reading 1% of the data fetched 1.05%.
- A full development run, with builds, installs and a 1 GiB file, ended
  with 1.0 GiB in the client cache. The daemon itself peaked at about
  610 MiB RSS with a 64 MiB object memory cache.

**Practical sizing:** a disk cache of a few times the active working set,
plus the kernel page cache. Cold-start cost is driven by the number of
round trips more than by bytes, because packing fetches many small files
per request.

**Prefetch matters as much as cache size once storage is remote.** With
20 ms per S3 round trip (simulated), cold 4 KiB random reads fall to about
36 IOPS, while sequential reads with read-ahead still reach 94 MiB/s.
Prewarming the directories a task will touch (`afs prewarm`, or a
snapshot-specific prefetch list recorded from the previous run) turns
round trips into parallel bulk fetches.

## 3. Can cold mounts become useful substantially faster than ZFS snapshot restores?

**Yes. Measured, locally:**

| moving the workspace to a fresh machine | time | transferred |
|---|---:|---:|
| ZFS: download the send stream, `zfs recv`, `git status` | 1.36 s | 374 MiB |
| agentfs: cold attach, `git status` | 230 ms | 9.5 MiB |

- That is 5.9× faster on a loopback network, with 2.5% of the bytes.
- The gap grows with link latency and workspace size, because ZFS must
  move the whole stream before anything is usable. Arithmetic from the
  byte counts, not a measurement: at 1 Gbit/s the ZFS stream alone needs
  at least 3.1 s.
- An incremental `zfs recv` would be small, but it needs the previous
  snapshot already on that machine. agentfs needs nothing locally.

With 20 ms per S3 round trip (simulated), the agentfs cold attach plus
`git status` took 625 ms. ZFS was not part of that run: its transfer is a
few large sequential requests, so latency adds little to it, and its cost
is bandwidth. The ZFS stream is 39× larger.

## 4. How expensive are metadata operations?

**Versioning operations are O(1) or O(change), and in absolute terms cost
milliseconds:**

| operation | measured |
|---|---|
| snapshot | 5 ms p50 (CLI process + RPC + one PostgreSQL transaction) |
| branch | 4 ms p50 from the CLI; 0.5 ms p50 through the SDK; 500 branches in 278 ms; 0 bytes of storage |
| checkpoint per agent turn | 5.9 ms p50, 11.4 ms p95, about 9 objects and 21 KiB per turn on a 20k-file tree |
| commit after editing 10 files | 13 ms at both 10k and 100k files |
| diff of 10 changes | 90 ms at 100k files (280 subtrees skipped by hash) |
| restore to a snapshot | 12 ms |
| attach | 5–13 ms, regardless of size |

**Per-file operations on a mount cost FUSE round trips, not database
operations.** A whole development run made only about 113 PostgreSQL
transactions, while creating, renaming and deleting tens of thousands of
files. File metadata lives in content-addressed objects, cached locally.

**Costs that grow with size:**

- the initial commit of a tree (3.7 s for 100k generated files, one-time);
- changing one entry in a very large directory, which rewrites that
  directory object.

## 5. Is PostgreSQL a suitable metadata engine at the expected scale?

**Yes for this design, because PostgreSQL holds only names and pointers,
not per-file metadata.**

- **What it stores:** filesystems, branches, snapshots, leases, mounts,
  the per-tenant blob index used for dedup and GC, and tokens.
- **Load per change:** one transaction per checkpoint, branch or snapshot.
- **Measured load:**
  - about 113 transactions per full benchmark run;
  - 32 concurrent agents checkpointing at once: p99 88 ms on a shared
    4-vCPU VM.
- **Contrast with JuiceFS**, which keeps per-file metadata in PostgreSQL.
  It was 100× ext4 on warm `find`/`stat` in the same environment
  (single run, default settings). PostgreSQL is a poor fit for per-file
  metadata; JuiceFS itself recommends Redis or TiKV for this.
- **Not measured:**
  - many server replicas;
  - millions of filesystems;
  - sustained checkpoint rates far above an agent-turn cadence.

  The heaviest table at scale would be the blob index (one row per unique
  object). It is append-mostly and partitionable by tenant.

## 6. Can filesystem branches be created cheaply regardless of repository size?

**Yes.**

- A branch is a row pointing at an existing root hash: 0.5 ms through the
  SDK and 4 ms from the CLI.
- 500 branches of a 20k-file tree took 278 ms and added 0 bytes of
  storage.
- In the versioning benchmark, 50 branches of the 313 MiB workspace took
  245 ms in total, against 981 ms for a single `cp -a` copy on ext4.
- Writes to a branch cost what they change: each checkpoint stores only
  new chunks and rewritten directory nodes.

## 7. How effective is structural sharing?

**Very effective for agent-style histories:**

- **Acceptance scenario:** 6 snapshots and 3 branches of a Go workspace
  held 173 MiB of logical data across all snapshots, in 25.5 MiB stored:
  a **6.8× sharing ratio**. Deduplication alone was 3.7×; compression
  supplied the rest.
- **Per-turn checkpoints:** about 21 KiB stored per turn on a 20k-file
  tree.
- **Edits within large files depend on content-defined chunking:**

  | 100-byte insert into a 128 MiB file | stored |
  |---|---:|
  | fixed 1 MiB chunks | 65 MiB |
  | FastCDC 1 MiB (default) | 2.5 MiB |

- **Deduplication is per tenant only.** Cross-tenant deduplication is not
  done, by design: it would let one tenant probe whether another holds
  specific content (see security.md).

## 8. What is the cost of durable remote writes?

**It depends on the mode; each is measured:**

- **Checkpointed (default).** Writes go to a local spool at local-disk
  speed (fio: 672 MiB/s sequential). Publishing costs in proportion to
  the change:
  - 5.9 ms p50 per agent turn;
  - 55 ms median at unmount;
  - 11.2 s for a fresh 1 GiB file (about 92 MiB/s to the local S3,
    including chunking, compression and hashing).
- **Durable.** Every `fsync` is a remote commit, with concurrent fsyncs
  group-committed. A single fsync took 52–111 ms in the semantics test;
  pjdfstest's full suite was 160 s in both modes.
- **Exposure in checkpointed mode:** a crash loses writes since the last
  checkpoint. The acceptance test showed recovery to exactly the last
  checkpoint after `kill -9`. Takeover took 19.5 s with a 10 s lease TTL:
  the lease had to expire.

With remote S3, publishing cost is dominated by bandwidth for large
changes and by round trips for small ones. One checkpoint is about one
batch of PUTs plus one PostgreSQL transaction, with uploads parallel and
packed. This was not separately measured under the simulated latency; the
local numbers above are a lower bound.

## 9. How much does small-file packing improve performance and storage efficiency?

**A lot for requests and time; little for bytes.** Same 5,000-file source
tree plus a 128 MiB file, FastCDC 1 MiB, with and without packing:

| | packed (8 MiB packs) | unpacked |
|---|---:|---:|
| PUT requests for the initial commit | 111 | 5,188 |
| initial commit | 1.59 s | 4.71 s |
| cold read of everything | 427 ms, 118 requests | 2.10 s, 5,193 requests |
| stored bytes | 134.1 MiB | 134.0 MiB |

- Packing cuts requests 44× and cold-read time 4.9× on local S3. Cloud S3
  prices and rate-limits per request, so the gap would be larger there.
- Storage is the same, because compression is per object.
- The cost is GC complexity. A pack is deleted only when entirely dead;
  compaction of partly dead packs is not implemented (see
  production-readiness.md).
- Inlining files up to 2 KiB in their directory entry matters too: without
  it, the cold read took 1.50 s instead of 427 ms.

## 10. Can direct filesystem access eliminate the need for many sandbox allocations?

**For inspection and small edits, yes.** The file API reads, writes, lists,
globs, greps, diffs and watches any branch or snapshot without mounting
anything. The execution-environment demo (`demos/exec-env-demo.sh`)
covers:

- reading, modifying and grepping a filesystem through the API with no
  environment;
- serialized shared writes from two environments through the gateway;
- diffs between branches.

Each API write is committed on return. Tasks such as "look at the repo",
"apply this patch" and "check what changed on branch X" need no sandbox.
Running builds or tests still needs compute, but the filesystem can be
attached to whichever compute is free, in milliseconds.

## 11. Is shared mutable access practical without unacceptable consistency complexity?

**Single writer per branch, with many readers, is practical. General
multi-writer POSIX sharing is not attempted.**

- **Write access:** each branch has one lease-holding writer.
  - A stale writer is fenced; its commit is rejected (integration test
    `TestLeaseFencingStaleWriter`).
  - A second writable mount is refused with "leased by another writer".
- **Read access:** any number of environments can mount immutable
  snapshots (demo step 2).
- **Shared mutation:**
  - happens through the file API gateway, which serializes writes and
    commits each call, with conditional writes on generation or version;
  - or through branches merged with `promote` and compare-and-swap on the
    expected head, with `afs conflicts` showing per-file conflicts.
- **What this avoids:** distributed locking, cache-coherence protocols
  and the failure modes of multi-writer network filesystems.
- **What it costs:**
  - no shared writable mount;
  - `flock`/`fcntl` locks are local to one mount.

For agents, which mostly work in isolation and merge, this is the right
trade.

## 12. Is a local writable overlay preferable for coding workloads?

**For write speed, yes. As the primary design, no.** Experiment B is
overlayfs with a local upper layer over an immutable agentfs lower layer.

| | overlay vs agentfs FUSE |
|---|---|
| builds, installs, small files | ext4 speed (10k creates 858 ms vs 2.46 s; deletes 85 ms vs 699 ms) |
| editing a large file | copies up the whole file: 100 random 4 KiB writes into a 1 GiB file took 5.44 s vs 56 ms |
| cold metadata walks | slower: two layers to look up |

**What it gives up:**

- live path-level visibility: diff, watch and the file API only see
  published state;
- publishing is a scan of the upper layer (`afs overlay-commit`), not
  incremental;
- hard links are not preserved.

**A good compromise:** keep agentfs as the source of truth and make the
overlay an optional mount mode for small-file-heavy, build-only sandboxes,
publishing at task end.

## 13. Is lazy block hydration more attractive than a distributed file-level implementation?

**Not as the primary design.** Experiment C (ext4 on an NBD device backed
by a chunked image in agentfs) is attractive at first sight:

- kernel ext4 speed for metadata and small files (10k creates 864 ms,
  deletes 50 ms, warm `find` 29 ms);
- trivial POSIX completeness;
- lazy hydration: attaching a clone of a 4 GiB image fetched 129 KB.

**Its costs, measured:**

- Cold random reads are poor: 1,854 IOPS, p99 5.6 ms. Each 4 KiB miss
  fetches a 256 KiB block. Cold sequential reads are 125 MiB/s.
- It makes 4× as many object requests (12.8k per run vs 3.2k), because
  blocks are too large to pack.
- **The filesystem is opaque to the platform.** No per-file diff, file
  API, search or dedup across workspaces; snapshots are only
  crash-consistent.
- **Content-defined chunking doesn't apply.** ext4 moves blocks around,
  so structural sharing works at block granularity only.

These are the properties that make agent workflows cheap: inspect without
a sandbox, diff branches, share and dedup. Block hydration is a good fit
for VM root disks and opaque images, not for workspaces.

## 14. Which workloads should remain on local ZFS?

- **Many-small-file churn on the critical path:** `pnpm install` and
  similar, large `git checkout`s, `rm -rf node_modules`. Locally these are
  1.6–13× faster than agentfs FUSE. An overlay or a local scratch
  directory serves them as well.
- **Workloads that need full POSIX semantics** agentfs does not provide:
  - databases running inside the sandbox, which need fsync-heavy,
    low-latency durability (in durable mode every fsync is a remote
    commit);
  - anything needing multi-process locking across machines, or shared
    writable mounts.
- **Huge, hot, random-access data:** cold 4 KiB random reads reached
  9.4k IOPS on agentfs against 20k on ext4 and 112k on ZFS's ARC.
- **Build caches and package stores** that are regenerated rather than
  shared. Storing them remotely only costs upload time (a 1 GiB publish
  took 11 s); they can stay on local disk excluded from checkpoints.

## 15. Which abstractions should be standardized independently of the physical storage implementation?

These are the interfaces the demo and acceptance tests used. None depends
on FUSE, NBD, PostgreSQL or SeaweedFS.

- **Filesystem / branch / snapshot naming** (`fs@ref:/path`), with O(1)
  branch and snapshot, CAS promote on an expected head, restore, and
  diff/conflicts by path.
- **Checkpoint as the unit of durability,** with explicit modes:
  immutable, checkpointed (publish at checkpoints), durable (publish on
  fsync). A checkpoint returns a snapshot id that can be referenced
  anywhere.
- **Single-writer leases with fencing** for mutable attachment, separate
  from read-only attachment.
- **The file API:** read and ranges, write with expected generation or
  version, list, stat, glob, grep, watch, historical reads. It works
  without compute.
- **Attachment as a capability:** an environment gets a scoped token
  (read, write or admin, optionally per filesystem), never storage or
  database credentials.
- **Usage accounting:** logical vs physical bytes, sharing ratio, bytes
  transferred per mount.

The storage beneath (content addressing, chunking, packing, Merkle
directories) can change without changing these. Experiments B and C reused
them unchanged.
