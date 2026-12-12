# ADR 0004: Durability modes: immutable, checkpointed, durable

Status: accepted

## Context
Publishing every `write()` remotely would make the filesystem unusable for
builds. Agent workloads need explicit consistency points (end of turn,
before a tool runs) more than per-write durability. Some programs (databases,
package managers) call `fsync` and expect it to mean something.

## Decision
- **immutable**: a read-only view of a snapshot or branch head.
- **checkpointed** (default): writes are buffered in a local spool. They
  become remotely durable at checkpoints: explicit (`afs ctl checkpoint`,
  SDK `Checkpoint`), periodic (`--checkpoint-every`), or at unmount. `fsync`
  orders data locally but does not publish. A crash loses changes since the
  last checkpoint. This is documented and tested (`TestCrashRecovery…`,
  acceptance step 10).
- **durable**: every durability barrier (`fsync`, `fdatasync`, `syncfs`, NBD
  FLUSH/FUA) publishes a commit before it returns. Concurrent barriers are
  group-committed into one commit.

We first considered a separate write-ahead journal table for durable mode,
and rejected it. The commit path is already incremental (only dirty regions
are rechunked, only dirty directories rewritten), so a barrier commit costs
about the same as a journal append. It also avoids a second recovery path.

## Consequences
- Checkpointed mode runs builds at local-spool speed.
- In durable mode `fsync` latency equals commit latency: upload plus one
  PostgreSQL transaction (see benchmarks).
- Every commit creates an unnamed checkpoint snapshot. Retention keeps the
  newest N per branch (`--keep-checkpoints`), and GC reclaims the rest.
