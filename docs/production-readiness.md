# Production readiness

This is a working prototype. The core is tested against real PostgreSQL, a
real S3 implementation, the Linux kernel FUSE client and pjdfstest:

- the data model;
- commit protocol, leases and fencing;
- GC safety;
- the POSIX surface.

It is not production-ready. This page lists what would have to change, in
rough priority order, and what is known to be missing.

## What is solid

| area | evidence |
|---|---|
| Crash-safe commits: head moves only after objects are durable, CAS + fencing in one transaction | `TestFailedUploadNeverPublishes`, `TestLeaseFencingStaleWriter`, `TestCrashRecoveryToLastCheckpoint`, acceptance step 10 (SIGKILL) |
| Snapshot immutability, branch isolation | engine tests, `TestEndToEndBranchingWorkflow`, acceptance steps 5–6 |
| GC never removes reachable objects, including under concurrent dedup | `TestGarbageCollectionSafety` (verifies every retained snapshot after a concurrent sweep), acceptance step 12 + `git fsck` |
| POSIX behaviour of the FUSE mount | pjdfstest 8,798/8,798 in checkpointed and durable modes, plus checkpoint + cold-remount metadata equality; targeted semantics tests (`tests/posix`) |
| Concurrency inside the engine | model-based random-op test (6 seeds × 400 ops), concurrent writes during commit, everything under `-race` |
| Object integrity | SHA-256 verified on upload (server) and on every read (client); forged objects rejected |

## Must fix before production

1. **Object data path.** All object bytes flow through `afs-server`. This
   keeps credentials out of sandboxes but makes the server a bandwidth hop
   (measured cold 1 GiB sequential read: see benchmarks).
   - Production should issue short-lived, prefix-scoped presigned URLs per
     mount for reads, and for writes to a staging prefix.
   - Or it should run a stateless, horizontally scaled object proxy tier.
   - Publish-time verification of uploaded objects would then move to an
     asynchronous verifier or to the commit path.
2. **Object-level authorization within a tenant.** Any tenant token can
   fetch any object of that tenant by hash. Filesystem-scoped object grants
   (capabilities derived from the roots a token may read) are needed for
   real per-filesystem isolation.
3. **Reachability validation at publish.** A malicious writer can publish a
   root that references missing objects. Before promotion or sharing, the
   server should verify new roots incrementally: only the objects new
   relative to the parent.
4. **TLS and authentication of `/metrics` and `/debug/stats`**; secret
   management for the commit-ticket HMAC key (currently random per process
   unless `AGENTFS_SECRET` is set; tickets don't survive a server restart
   otherwise).
5. **Large directories.** A directory is one object, so changing one entry
   in a 100k-entry directory rewrites the whole directory. Directories
   should be sharded into a B-tree or HAMT of nodes.
6. **Pack compaction.** A pack is deleted only when it is entirely dead.
   Long-lived filesystems with churn accumulate partially dead packs. A
   compactor should rewrite live frames whose packs are mostly garbage
   (`live/total < threshold`).
7. **Memory bounds on the client.**
   - Materialized nodes are never evicted while a volume is open. Walking a
     multi-million-file tree holds every node in memory.
   - Clean, unreferenced subtrees should be evictable back to their
     on-object form.
8. **Server-side gateway scaling.**
   - Gateways are per-process. Running two server replicas would need
     gateway affinity (route a branch's file-API traffic to the replica that
     holds its lease) or a lease-forwarding protocol.
   - Leases themselves are already safe across replicas, because they live
     in PostgreSQL.
9. **Quotas.**
   - The tenant quota on logical head bytes is checked at publish.
   - There are no rate limits, request-size budgets per tenant, or caps on
     snapshot or branch counts.
   - Per-mount local cache and spool sizes are bounded only by flags.

## Known functional gaps

| gap | notes |
|---|---|
| Shared multi-writer FUSE mounts of one branch | By design (ADR 0002): one writer per branch. Shared mutable access works through the file API gateway (serialized). |
| Distributed locks | `flock`/`fcntl` locks work between processes on one mount (kernel-local), not across mounts. Consistent with single-writer branches. |
| Line-level merge | Conflicts are detected per file; promotion picks a side. |
| atime | Persisted only when set explicitly (`utimensat`, `touch -a`); reads never update it (noatime semantics). An explicit atime of exactly the epoch (0) is not representable. |
| Hard links in imports/overlay-commit | `afs import` and `overlay-commit` copy hard-linked files as separate files. Hard links created on a FUSE mount are preserved. |
| `fallocate`, `O_DIRECT`, `copy_file_range` reflink | `fallocate` is not implemented (every mode returns `EOPNOTSUPP`; tools fall back to writing). `O_DIRECT` goes through the regular buffered path. `copy_file_range` falls back to a read/write copy in the kernel. |
| xattr namespaces | `user.*`, `trusted.*` (as root) and `security.*` are stored. POSIX ACLs (`system.posix_acl_*`) are stored as opaque xattrs; the kernel does not enforce them because ACL support isn't negotiated. |
| Durable mode fsync cost | Each barrier is a full commit: upload, then a PostgreSQL transaction. Group commit amortizes concurrent barriers, but a single-threaded fsync-heavy program (databases) pays a round trip per fsync. |
| Server restart and in-flight commit tickets | Tickets are signed with an in-memory key unless `AGENTFS_SECRET` is set. |
| Windows/macOS clients | FUSE mount is Linux-only. The SDK, CLI and file API work everywhere. |

## Experiments B and C (not production paths)

- **`afs overlay-commit`** handles whiteouts, opaque dirs, symlinks, modes,
  mtimes and user xattrs. It does not handle `redirect_dir` or `metacopy`
  (both disabled at mount) or hard links.
- **`afs nbd`:**
  - serves simple replies only (no structured replies or block-status);
  - TRIM is accepted but doesn't free space;
  - one connection per device;
  - concurrent overlapping writes are not ordered beyond what the kernel
    guarantees.

## Operational readiness

| need | status |
|---|---|
| Metrics | Prometheus endpoint with the metrics listed in architecture.md |
| Tracing | OTLP export supported; spans are not yet propagated from client to server across RPCs |
| Logs | Structured JSON (slog) |
| Migrations | Embedded SQL migrations under an advisory lock; no down-migrations |
| Backup / DR | PostgreSQL holds the only copy of the names (heads, snapshots). Losing it loses the mapping, though all objects remain. A periodic export of `branches`/`snapshots` into the object store (roots are self-describing) would make the store recoverable from S3 alone. |
| Upgrades | Encoding is versioned (version byte per object kind) and has been extended compatibly once (atime flag). |
| Load testing | Single-node local measurements only (see benchmarks). No multi-node or multi-hour soak tests. |
