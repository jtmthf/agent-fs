# POSIX support

agentfs does **not** claim full POSIX compliance. This page records what was
tested, how, and what is unsupported or only partly supported.

## How it was tested

| suite | what | result |
|---|---|---|
| [pjdfstest](https://github.com/pjd/pjdfstest) on a FUSE mount, checkpointed mode | 238 test files, 8,798 assertions: chmod, chown, link, mkdir, mkfifo, mknod, open, rename, rmdir, symlink, truncate, unlink, utimensat, ftruncate, granular permissions | **all pass** (`tests/posix/results/pjdfstest-checkpointed.txt`) |
| pjdfstest, durable mode (fsync = remote commit) | same | **all pass** (`tests/posix/results/pjdfstest-durable.txt`) |
| Persistence check after pjdfstest | build a tree with every file type, modes, owners, xattrs, hard links, sparse files; checkpoint; cold remount (empty cache) read-only; compare `find -printf` + `getfattr` + sha256 manifests | **identical** |
| `tests/posix/semantics.py` (targeted semantics on real mounts, both modes) | 14 tests: open/read/write, unlinked open files, atomic rename-replace under 4 concurrent readers (200 replacements), `renameat2` NOREPLACE/EXCHANGE, 8 processes × 500 `O_APPEND` writes, truncate/sparse/`SEEK_HOLE`, multiple fds, `MAP_SHARED` mmap, flock + fcntl locks across processes, exec bits, symlinks/hard links, directory ops, 16 concurrent writers, fsync | **14/14 in checkpointed and in durable mode**; cross-client check: after `fsync`, another client sees the data immediately in durable mode and only after a checkpoint in checkpointed mode, as documented (`tests/posix/results/semantics.txt`) |
| Engine model-based test | random sequences of create/write/truncate/rename/link/unlink/mkdir/rmdir/setattr against an in-memory model, with commits and reopen in between | pass, 6 seeds × 400 ops, `-race` |

The environment was Linux 6.8 (Ubuntu 24.04 container in a colima VM),
go-fuse v2.12.1 and FUSE protocol 7.x. The tests ran as root inside the
container, so permission tests use pjdfstest's own uid switching.

**A bug found by these tests.** The first semantics run found one bug,
which has been fixed. If a rename replaced a file between a reader's path
lookup and its `open`, the open could fail with `ESTALE`. The engine had
dropped the replaced inode as soon as it had no open handles, while the
kernel still referenced it. Inodes now stay alive until the kernel sends
`FORGET`. This is covered by `TestHeldInodeSurvivesUnlink` and the
rename-under-readers test. pjdfstest was rerun after the fix: still 8,798/8,798
in both modes.

## Behaviour matrix

| behaviour | status | notes |
|---|---|---|
| Regular files, dirs, symlinks, FIFOs, sockets, device nodes | supported | Device nodes are stored as metadata only. |
| Modes, uid/gid, setuid/setgid/sticky | supported | Writing clears setuid/setgid. Permission checks are done by the kernel (`default_permissions`). |
| Hard links | supported | Stable inode numbers within a lineage; `nlink` is correct across commits and remounts. |
| rename, including over existing files and dirs; `RENAME_NOREPLACE`, `RENAME_EXCHANGE` | supported | Atomic within a mount. |
| Unlinked-but-open files | supported | Kept alive until the last close; never published. |
| Sparse files, `SEEK_DATA`/`SEEK_HOLE` | supported | All-zero chunks are stored as holes. |
| truncate / ftruncate (grow and shrink) | supported | |
| `O_APPEND` concurrent appenders on one mount | supported | Serialized by the kernel. |
| Extended attributes | supported | `user.*`; `trusted.*` and `security.*` when root. POSIX ACL xattrs are stored but not enforced. |
| mtime / ctime | supported | Nanosecond resolution. |
| atime | partial | noatime semantics: reads never update atime. An explicit `utimensat` atime is persisted. Atime exactly 0 (the epoch) is not representable and reads back as mtime. |
| `mmap` shared writable | supported | Through the kernel page cache; written back on msync/munmap/close. |
| `fsync` / `fdatasync` | supported | checkpointed: local only, durable at the next checkpoint. durable: returns after a remote commit (group-committed). |
| `flock`, `fcntl` locks | partial | Enforced between processes **on the same mount** (kernel-local). Not across mounts or machines. |
| `fallocate` | unsupported | Returns `EOPNOTSUPP`; most tools fall back to writing. |
| `O_DIRECT` | partial | Accepted, served through the normal buffered path. |
| `copy_file_range` reflink | unsupported | The kernel falls back to read/write copy. |
| Multiple writable mounts of one branch | unsupported by design | Single writer per branch (ADR 0002). A second writable mount fails with lease-held. Use branches, or the file API gateway. |
| Cross-mount coherence | by design | Other mounts see a branch's changes only at the next checkpoint and remount. Immutable mounts never change. |
| Max file size | 4 TiB | `EFBIG` above that. |
| Max name length | 255 bytes | `ENAMETOOLONG`. |
| Very large directories | works, but slow to change | A directory is one object, so changing it rewrites the whole directory on commit (see production-readiness.md). |
| statfs | partial | Fixed 1 TiB capacity and 2³² inodes; used bytes and inode counts are real (logical bytes of the mount). Not a quota. |
| inotify | local only | Kernel inotify sees changes made through the same mount. Remote changes arrive via `afs watch` or the Watch API. |
