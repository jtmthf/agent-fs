# ADR 0001: Filesystem metadata is an immutable Merkle tree in object storage

Status: accepted

## Context
Snapshots, branches and clones must be cheap (O(1)), and they must stay cheap
when there are hundreds of branches. Execution environments must be able to
attach a snapshot without downloading it. The database must not become the
bottleneck for per-file operations of every sandbox.

Alternatives considered:
- **Per-inode rows in PostgreSQL (JuiceFS-style).** Snapshots then need either
  a full copy of the inode rows or a versioned-row scheme (MVCC with
  validity ranges). Every `stat`, `readdir` and `lookup` from every sandbox
  becomes a database round trip, unless there is a cache with an invalidation
  protocol.
- **A block image per filesystem (OverlayBD-style).** Snapshots are cheap,
  but the image is opaque. Diff, path-level APIs and server-side grep need a
  filesystem implementation on the server. We evaluate this as experiment C.

## Decision
Each version of a filesystem is a content-addressed Merkle tree:
`Root → DirNode → (Entry with embedded attributes + content extents | child DirNode)`.
The objects are immutable, encoded deterministically and named by the SHA-256
of their bytes. PostgreSQL stores only the *named pointers*: filesystems,
branches → head root, snapshots → root, leases, mounts, and the blob index.

- A snapshot is one row pointing at an existing root. A branch is a row with
  a head pointer. A clone is a new filesystem row pointing at the same root.
- A directory's hash covers its whole subtree. Diff therefore skips identical
  subtrees without reading them, and rename detection uses stable inode
  numbers.
- Attributes are embedded in directory entries, so `readdir` + `stat` of a
  whole directory costs one object fetch.
- Inodes with more than one link live in a root-level link table, so hard
  links stay correct without a global inode table.

## Consequences
- O(1) snapshots, branches and clones. Measured in `docs/benchmarks.md`.
- Attaching a version downloads one root object; the rest hydrates lazily.
- Writers rewrite every directory on the path from a change to the root.
  This costs O(depth) objects per commit, and it is batched: many changes
  under the same directories share those rewrites.
- A very large directory is a single object. Changing one entry rewrites the
  whole directory (see production-readiness: directory sharding).
- Readers need no database access to read file data or metadata. The
  database load is per commit and per attach, not per file operation.
