# Alternative architectures (spec §17)

The primary implementation is **A**: a file-level engine over object
storage, mounted with FUSE. Two alternatives are implemented as minimal
proofs of concept. They are kept separate from the primary path: each is one
CLI command reusing the engine, with no special cases in the core.

## B. Immutable object-backed base + local writable overlay

```
overlayfs (kernel)
 ├─ upperdir: local ext4            ← all writes, at local-disk speed
 └─ lowerdir: agentfs mount, --mode immutable (branch head, lazily hydrated)
publish:  afs overlay-commit UPPERDIR FS@BRANCH   → one commit on the branch
```

- `afs overlay-commit` (`cmd/afs/experiments_linux.go`) walks the upper
  directory and applies it to a session on the branch:
  - regular files, directories, symlinks, modes, ownership, mtimes and
    `user.*` xattrs are copied;
  - whiteouts (character device 0/0) become deletions;
  - opaque directories (`trusted.overlay.opaque=y`) replace the lower
    directory.
  
  It then checkpoints. Unchanged file content deduplicates against the base,
  because copied-up files have the same hashes.
- Limits:
  - copy-up copies whole files, so a 1-byte change to a 1 GiB file copies
    1 GiB locally;
  - `metacopy` and `redirect_dir` must stay off;
  - hard links in the upper layer are published as separate files;
  - publishing is not incremental across checkpoints. After a commit,
    you remount with an empty upper layer over the new head. Otherwise the
    next commit republishes the same upper layer, which deduplicates but is
    re-scanned.
- Benchmark target `overlay` in `benchmarks/run.sh`. A "cold reset"
  publishes the upper layer, then remounts everything empty, which is what
  moving the environment to a new machine looks like in this design.

## C. Object-backed virtual block device

```
ext4 (kernel)  on  /dev/nbdN  ←NBD→  afs nbd  →  engine.Volume file /disk.img (fixed 256 KiB chunks)
```

- `internal/nbd` is a minimal NBD server:
  - fixed-newstyle handshake with `OPT_EXPORT_NAME`, `OPT_GO` and
    `OPT_INFO`;
  - commands READ, WRITE, FLUSH, FUA, TRIM (advisory) and WRITE_ZEROES;
  - concurrent requests, with FLUSH waiting for all earlier requests.
- The disk image is an ordinary sparse file in an agentfs filesystem, so it
  gets lazy fetching (only touched blocks are fetched), snapshots and
  branches (snapshot the filesystem holding the image), and dedup and
  compression of blocks.
- `afs nbd` attaches it with the kernel `nbd-client`. In durable mode, NBD
  FLUSH/FUA publish a commit.
- Limits:
  - the image is opaque, so diff, the file API, grep and `afs cat` only see
    one big file. Path-level operations need the block device mounted
    somewhere;
  - a snapshot taken while ext4 is mounted is only crash-consistent: it is
    equivalent to pulling the plug, and ext4's journal replays it. For
    clean snapshots, freeze (`fsfreeze`) or unmount first;
  - one writer per image (same as A).
- Benchmark target `nbd` in `benchmarks/run.sh`.

Results and the comparison with A are in
[docs/benchmarks.md](../docs/benchmarks.md#alternative-architectures) and
[docs/findings.md](../docs/findings.md).
