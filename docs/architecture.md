# agentfs architecture

agentfs is a versioned filesystem for agent execution environments. Data
lives in S3-compatible object storage, named heads live in PostgreSQL, and
clients mount it with FUSE or use it through an API. Snapshots, branches and
clones are O(1) metadata operations. Clients hydrate data lazily. Execution
environments never hold storage credentials.

```
 execution environment (container/VM)            control plane                     durable state
┌────────────────────────────────────┐        ┌───────────────────────────┐     ┌────────────────────┐
│ tools: git, rg, pnpm, tsc, go ...  │        │ afs-server                │     │ PostgreSQL         │
│        │ POSIX                     │        │  ├ auth (bearer tokens)   │────▶│  filesystems,      │
│  /dev/fuse                         │        │  ├ FilesystemService      │     │  branches → head,  │
│        ▼                           │ Connect│  │  (create/branch/snap/  │     │  snapshots, leases │
│ afs mount ─ engine.Volume ─────────┼───RPC──▶  │   diff/promote/gc)     │     │  (fencing), mounts,│
│   ├ overlay: dirty nodes + spool   │ bearer │  ├ FileService (gateway: │     │  blob index, audit │
│   ├ objects.Reader: mem LRU,       │ token  │  │  read/write/grep/glob/ │     └────────────────────┘
│   │  disk cache, pack segments,    │  only  │  │  watch, server-side)   │     ┌────────────────────┐
│   │  singleflight, read-ahead      │        │  └ SessionService        │────▶│ S3 (SeaweedFS here)│
│   └ objects.Writer: chunk, pack,   │        │     (leases, tickets,     │     │  t/{tenant}/o/…    │
│      compress, dedup lookup        │        │      publish, verified    │     │  t/{tenant}/p/…    │
│ afs ctl (checkpoint/stats/prewarm) │        │      object get/put)      │     │  immutable objects │
└────────────────────────────────────┘        └───────────────────────────┘     └────────────────────┘
        SDK sessions (pkg/client) and `afs nbd` (block device) use the same engine.
```

## Code map

| path | role |
|---|---|
| `internal/core` | Hashes, the object model (`Ref`, `Entry`, `DirNode`, `Root`, `Manifest`, `LinkTable`), deterministic encoding, zstd framing |
| `internal/chunker` | Fixed and FastCDC chunkers |
| `internal/objects` | Object API (`Lookup/Put/PutPack/Get/GetPackRange`); `Writer` (batching, packing, compression, dedup); `Reader` (caches, pack segments, prefetch); `Direct` implementation over a `storage.Store` |
| `internal/storage` | Object store interface, S3 (minio-go) and local backends, metering and fault-injection wrappers |
| `internal/cache` | Sharded in-memory LRU, persistent disk cache |
| `internal/engine` | The filesystem: `Volume` (POSIX operations over a lazily materialized overlay of a Merkle root), commit, diff and three-way conflicts, path helpers, watch |
| `internal/meta` | PostgreSQL metadata store (pgx): schema in `migrations/`, CAS publish with fencing, leases, blob index, GC claims |
| `internal/gc` | Mark and sweep with grace window and atomic claims; `Verify`; `Referenced` (per-filesystem physical usage) |
| `internal/service` | Business logic: authorization, ref resolution, branching, promote/restore, commit tickets, gateway volumes, usage |
| `internal/server` | ConnectRPC handlers, auth interceptor, error/errno mapping, `/metrics`, `/debug/stats` |
| `internal/fusefs` | go-fuse adapter for `engine.Volume` |
| `internal/nbd` | NBD server exporting a file of a volume (experiment C) |
| `pkg/client` | Go SDK: Connect clients, `RemoteObjects` (object API over RPC), `Session` (lease, mount registration, checkpoint, group commit) |
| `cmd/afs`, `cmd/afs-server`, `cmd/afs-bench` | CLI, server, benchmark driver |
| `api/agentfs/v1/agentfs.proto` | API definition |

## Data model

**Objects.** Each object is immutable and named by the SHA-256 of its
uncompressed bytes. It is stored as one frame: a 1-byte codec flag (raw or
zstd) followed by the payload. Kinds:

- **chunk**: file data.
- **dir**: a sorted list of `Entry{name, attr, content | subtree}`.
- **manifest**: the extent list of a file with many chunks.
- **links**: the link table for inodes with nlink > 1.
- **root**: `{root attr, tree ref, links ref, next inode number, stats, parent root, time}`.

A reference (`Ref`) carries `(hash, logical size, stored size, pack id,
offset)`, so locating an object never requires an index lookup.

**Files** are represented as one of:

- *inline* bytes (up to 2 KiB by default, stored in the directory entry);
- *extents* `[(file offset, Ref)]` embedded in the entry;
- a *manifest* reference, for files with more than 64 extents.

Holes are simply missing extents, so files are sparse.

**Directories** embed full attributes (mode, uid, gid, size, mtime, ctime,
optional atime, rdev, symlink target, xattrs) in each entry. A directory's
hash therefore covers its entire subtree. Inode numbers are allocated from
`Root.NextIno` and stay stable within a lineage of versions, which gives
exact rename detection in diffs and stable `st_ino` across remounts.

**Packs.** Objects under 256 KiB (most source files, all directory nodes) are
concatenated into packs of about 8 MiB named by a random 256-bit id. A pack
ends with an index footer and the magic `AFSPACK1`. Readers fetch 1 MiB
*segments* of a pack with range GETs, so reading neighbouring small objects
(files of one directory are written together) costs one request.

## Versioning

| operation | what happens | cost |
|---|---|---|
| snapshot | insert a row `(fs, root, name)` | one transaction |
| branch | insert a row `(fs, name, head = snapshot)` | one transaction |
| clone filesystem | new filesystem row and head pointing at the same root | one transaction |
| restore / promote | compare-and-swap the target branch head to an existing root | one transaction |
| diff | walk both trees and skip subtrees with equal hashes | O(changed directories) object reads |
| conflicts | diff base→ours and base→theirs, intersect paths, then compare ours↔theirs | two diffs |

All of these are independent of filesystem size. Measured numbers are in
[benchmarks.md](benchmarks.md).

## The engine: writes and commits

`engine.Volume` sits on top of a base root:

- It materializes a node only when the node is accessed. Loading a directory
  fetches one object, and its subdirectories are prefetched.
- Mutations mark nodes dirty and mark their ancestors for *rebuild*.
- Written file data goes to a per-file sparse **spool** file on local disk.
  An interval set records which byte ranges are dirty; clean ranges are read
  from the committed extents.
- Unlinked-but-open files keep their node and spool until the last
  `release`.

`Commit(publish)` works as follows:

1. **Cut**, under the volume lock. Its cost is proportional to the dirty
   bytes: hashing at about 1 GB/s plus memory copies.
   - Collect dirty files with their generation numbers.
   - Plan which byte regions need rechunking: the dirty ranges, extended to
     chunk boundaries so unchanged chunks keep their hashes.
   - Chunk and hash those regions. All-zero chunks become holes.
   - Re-encode only the dirty directories, bottom-up, and the root.
   - Hand the objects to the writer and clear the dirty flags
     optimistically.
2. **Flush**, without the lock, so the filesystem stays writable and readable
   during uploads:
   - batch-look up the hashes in the dedup index;
   - upload only the missing objects, packed and compressed, with bounded
     concurrency.
3. **Publish**, through the callback:
   - a FUSE session sends `Publish(expected head, fencing token, ticket, root)`;
   - the server checks everything in one PostgreSQL transaction (ADR 0003).
4. **Apply**:
   - replace each file's local overlay with committed extents, but only if
     the file's generation didn't change during the flush;
   - files written meanwhile stay dirty for the next commit.
   - If the publish fails, the dirty flags are restored.

Durability modes (ADR 0004):

- **immutable**: read-only.
- **checkpointed**: commit at explicit, periodic or unmount checkpoints.
- **durable**: every `fsync`/`fdatasync`/`syncfs`/NBD FLUSH commits;
  concurrent barriers are group-committed.

## Reads and caching

`objects.Reader` serves `Load(ref)` and `ReadAt(ref, off)` through these
layers:

1. **Memory**: sharded LRU caches for objects and for pack segments, plus
   a decoded-directory LRU in `engine.Env`.
2. **Local disk cache**: content-addressed files under the cache dir, with
   capacity-bounded LRU eviction rebuilt from mtimes at startup.
   Keys:
   - `c/` standalone objects
   - `m/` metadata
   - `s/` pack segments
   
   Disk entries are verified on load (configurable). Because objects are
   immutable, the cache never needs invalidation.
3. **Remote**: `RemoteObjects` (over RPC) or `Direct` (server-side). Fetches
   are coalesced with singleflight, and integrity is verified on arrival.

Prefetching:

- sequential reads trigger read-ahead of the next N chunks;
- loading a directory prefetches its subdirectories;
- `afs prewarm` / `afs ctl prewarm` hydrate a subtree explicitly.

Kernel caching. The mount is the only writer of its branch, or immutable, so
the kernel can cache aggressively:

- entry, attribute and negative TTLs of 1 h (`--cache-ttl`);
- `FOPEN_KEEP_CACHE` keeps page-cache data across open and close;
- `FOPEN_CACHE_DIR` caches directory listings.

Kernel invalidation for local changes is enough, because nothing else
changes the data under the mount.

## Coordination and failure handling

- **Leases with fencing tokens** give each branch a single writer (ADR 0002).
  A writer that misses renewals loses the lease, and its late publish is
  rejected (`TestLeaseFencingStaleWriter`).
- **CAS publish**: a commit's expected head must equal the current head.
  Promote and restore can take an expected head too.
- **Commit tickets**: the server signs a timestamp with HMAC, and a publish
  is valid only within `MaxCommitAge` (20 min) of its ticket. This bounds
  in-flight commits for GC.
- **Mount registry and pins**: active mounts heartbeat their root, and GC
  treats mounted roots as live, even if the branch head has since moved.
- **Crash of a client**: the lease expires, and a new client attaches the
  last published head. Spool data of the crashed client is discarded. That
  is the documented loss window of checkpointed mode
  (`TestCrashRecoveryToLastCheckpoint`, acceptance step 10).
- **Crash of the server mid-commit**: either the PostgreSQL transaction
  committed or it didn't. Objects uploaded without a publish are garbage.
- **Object store unavailable**: commits fail without moving the head, and
  the working state stays dirty and retryable
  (`TestFailedUploadNeverPublishes`). Reads of cached data keep working.

## Garbage collection

`afs gc` (or `GarbageCollect`) runs per tenant:

1. Prune unnamed checkpoints beyond the retention count.
2. **Mark** from all branch heads, snapshots, live mounts and pins. Each
   metadata object is visited once, eight walks run in parallel, and every
   reached chunk, pack and metadata object is marked live.
3. List the tenant's object prefixes and the blob index.
4. Collect candidates: unmarked objects older than the grace window whose
   index rows were not touched during the window.
5. Sweep each candidate after an atomic claim in PostgreSQL (`ClaimStandalone`
   / `ClaimPack`, which re-check `touched_at`). Then delete the index rows.
   Quarantine mode moves objects instead of deleting them.

Dry runs report candidates without deleting. `gc.Verify` checks that every
object reachable from a root exists.

## Programmatic access without FUSE

The gateway (`internal/service/gateway.go`) opens a server-side writable
`Volume` per branch, holds that branch's lease, and commits every mutating
API call before returning. It is closed after 30 s of inactivity.

- Reads use the gateway volume if one is open; otherwise a cached read-only
  volume at the branch head.
- Conditional writes take an `expected_generation` (branch) and/or an
  `expected_version` (file).
- `Glob`, `SearchPaths` and `Grep` run server-side. `Watch` streams
  namespace events plus commit events from any writer.

## Multi-tenancy and security

See [security.md](security.md). In summary:

- object keys are prefixed per tenant, and deduplication never crosses
  tenants;
- tokens carry an access level and an optional filesystem scope;
- the server verifies every uploaded object;
- path resolution cannot escape the filesystem root;
- credentials for PostgreSQL and S3 exist only in `afs-server`.

## Observability

- **Prometheus `/metrics`** (OpenTelemetry metrics) with:
  - object requests, bytes, errors and latency per operation;
  - cache hits and misses per layer;
  - filesystem operation latency and errors;
  - metadata transactions and latency;
  - version operation latency;
  - GC statistics;
  - active leases, mounts and gateways.
- **OTLP traces** if `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
- **JSON logs** via slog.
- **`/debug/stats`** gives a JSON snapshot of counters and latency
  percentiles.
- **`afs ctl stats MOUNTPOINT`** shows per-mount transfer, cache and latency
  figures.
