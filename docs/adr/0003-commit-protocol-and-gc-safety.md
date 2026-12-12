# ADR 0003: Crash-safe commit protocol and GC that is safe against concurrent commits

Status: accepted

## Decision
**Commit:**
1. Cut: under the volume lock, chunk and hash the dirty file regions and
   re-encode the dirty directories. Clear the dirty flags optimistically
   and record a generation number per file.
2. Upload the new objects without holding the lock. Small objects are packed
   into packs of about 8 MiB. Nothing is published yet, and the filesystem
   stays writable during the upload.
3. Register the uploaded objects in the blob index only after they are
   durable.
4. Publish: one PostgreSQL transaction locks the branch row
   (`SELECT … FOR UPDATE`), checks the fencing token, compare-and-swaps the
   head (expected head = parent), checks the commit ticket age, inserts the
   snapshot row and bumps the generation.
5. Only after a successful publish are local file overlays replaced by
   committed extents, and only for files whose generation did not change
   during the upload.

A crash at any point before step 4 leaves the head unchanged. Uploaded
objects become unreferenced garbage that GC reclaims after the grace period.
A crash after step 4 loses nothing that was acknowledged.

**GC (mark and sweep with a grace window):**
- Mark: everything reachable from branch heads, retained snapshots, mounts'
  pinned roots and explicit pins.
- Sweep candidates are objects that are unreachable **and** older than the
  grace window **and** whose blob-index row was not touched within the
  window. A dedup lookup by a committing writer touches the row.
- Every deletion first *claims* the object in PostgreSQL atomically (it
  re-checks `touched_at`), so a writer that deduplicates against an object at
  the last moment either revives it before the claim or sees it as missing
  and uploads it again.
- In-flight commits are bounded by a server-signed **commit ticket**. A
  publish whose ticket is older than `MaxCommitAge` is rejected, and the
  server requires `GCGrace > MaxCommitAge`. A commit cannot reference objects
  that GC considered dead before the commit started.

## Consequences
GC is safe without stopping writers. This is tested in
`tests/integration` (`TestGarbageCollectionSafety`): a writer deduplicates
against garbage while GC sweeps, and every retained snapshot is then
verified to be complete in object storage. The cost is that garbage lives
for at least the grace window.
