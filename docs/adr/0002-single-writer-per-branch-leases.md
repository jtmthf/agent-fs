# ADR 0002: One writer per branch, enforced by fenced leases; concurrency through branches

Status: accepted

## Context
Several clients may try to write to the same filesystem. Real POSIX
multi-writer coherence needs distributed locking of inodes, byte ranges and
directories, plus cache invalidation callbacks. That is what makes
distributed filesystems slow and complex. Agent workloads mostly need
isolation (one sandbox per task) plus a way to merge or select results.

## Decision
- Each branch has at most one writer at a time: a mount, a session, or the
  server-side gateway that serves the file API. The writer holds a lease
  (TTL, renewed in the background) carrying a monotonically increasing
  **fencing token**.
- A commit is published by compare-and-swap on the branch head, inside a
  PostgreSQL transaction that also verifies the fencing token. A writer that
  lost its lease (paused VM, network partition) is rejected with
  `stale_writer`, even if it wakes up holding a valid-looking root.
- Concurrency happens through branches. N agents get N branches created in
  O(1); results are compared with diff and three-way conflict detection,
  then promoted with a compare-and-swap on the target head.
- Readers of a branch see committed versions only: snapshot isolation. A
  mount can follow the head by remounting; the file API always reads the
  latest head.

## Consequences
- No distributed lock manager, no cache invalidation protocol. The kernel
  page and dentry caches can use long TTLs because nobody else changes the
  data under them.
- Two writers cannot modify the same branch concurrently through FUSE. API
  clients can: their writes are serialized through the gateway, which holds
  the branch lease and commits each mutation.
- Merging is at file granularity (detect conflicts, promote one side). There
  is no line-level merge.
