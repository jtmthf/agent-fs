#!/usr/bin/env python3
"""Targeted POSIX semantics tests for an agentfs FUSE mount (spec §7).

usage: semantics.py MOUNTPOINT
Each test prints PASS/FAIL; exit status is the number of failures.
"""
import errno
import fcntl
import mmap
import multiprocessing as mp
import os
import stat
import subprocess
import sys
import threading
import time

ROOT = sys.argv[1]
results = []


def test(fn):
    name = fn.__name__
    d = os.path.join(ROOT, "sem-" + name)
    os.makedirs(d, exist_ok=True)
    try:
        detail = fn(d) or ""
        results.append((name, True, detail))
        print(f"PASS {name} {detail}")
    except Exception as e:  # noqa
        results.append((name, False, repr(e)))
        print(f"FAIL {name}: {e!r}")
    return fn


@test
def open_read_write_close(d):
    p = os.path.join(d, "f")
    fd = os.open(p, os.O_CREAT | os.O_RDWR, 0o644)
    assert os.write(fd, b"hello world") == 11
    assert os.pread(fd, 5, 6) == b"world"
    os.lseek(fd, 0, os.SEEK_SET)
    assert os.read(fd, 100) == b"hello world"
    os.close(fd)


@test
def unlinked_open_file(d):
    p = os.path.join(d, "u")
    fd = os.open(p, os.O_CREAT | os.O_RDWR, 0o644)
    os.write(fd, b"still here" * 100000)
    os.unlink(p)
    assert not os.path.exists(p)
    assert os.fstat(fd).st_nlink == 0
    os.write(fd, b"!")  # writable after unlink
    os.lseek(fd, 0, os.SEEK_SET)
    data = os.read(fd, 2_000_000)
    assert data.startswith(b"still here") and data.endswith(b"!"), len(data)
    os.close(fd)
    assert "u" not in os.listdir(d)


@test
def atomic_rename_replace_under_readers(d):
    """Readers must always see either the old or the new complete file."""
    p = os.path.join(d, "target")
    with open(p, "wb") as f:
        f.write(b"A" * 65536)
    stop = threading.Event()
    bad = []

    def reader():
        while not stop.is_set():
            try:
                with open(p, "rb") as f:
                    b = f.read()
            except OSError as e:
                # ENOENT: rename exposed a missing target. ESTALE: the old
                # inode vanished between lookup and open. Neither may happen.
                bad.append(errno.errorcode.get(e.errno, str(e.errno)))
                continue
            if b not in (b"A" * 65536, b"B" * 65536):
                bad.append(len(b))

    ts = [threading.Thread(target=reader) for _ in range(4)]
    for t in ts:
        t.start()
    for i in range(200):
        tmp = os.path.join(d, f"tmp{i}")
        with open(tmp, "wb") as f:
            f.write((b"B" if i % 2 == 0 else b"A") * 65536)
        os.rename(tmp, p)
    stop.set()
    for t in ts:
        t.join()
    assert not bad, bad[:5]
    return "(200 replacements, 4 concurrent readers)"


@test
def rename_noreplace_and_exchange(d):
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    a, b = os.path.join(d, "a"), os.path.join(d, "b")
    open(a, "w").write("a")
    open(b, "w").write("b")
    AT_FDCWD, NOREPLACE, EXCHANGE = -100, 1, 2
    r = libc.renameat2(AT_FDCWD, a.encode(), AT_FDCWD, b.encode(), NOREPLACE)
    assert r == -1 and ctypes.get_errno() == errno.EEXIST
    assert libc.renameat2(AT_FDCWD, a.encode(), AT_FDCWD, b.encode(), EXCHANGE) == 0
    assert open(a).read() == "b" and open(b).read() == "a"


def _appender(p, i, n):
    fd = os.open(p, os.O_WRONLY | os.O_APPEND)
    for j in range(n):
        os.write(fd, f"writer{i:02d} line{j:05d}\n".encode())
    os.close(fd)


@test
def concurrent_appends(d):
    p = os.path.join(d, "log")
    open(p, "w").close()
    procs = [mp.Process(target=_appender, args=(p, i, 500)) for i in range(8)]
    for pr in procs:
        pr.start()
    for pr in procs:
        pr.join()
    lines = open(p).read().splitlines()
    assert len(lines) == 4000, len(lines)
    expected = {f"writer{i:02d} line{j:05d}" for i in range(8) for j in range(500)}
    assert set(lines) == expected, "lost, duplicated or torn lines"
    for i in range(8):
        mine = [l for l in lines if l.startswith(f"writer{i:02d}")]
        assert mine == sorted(mine), f"writer {i} out of order"
    return "(8 processes x 500 O_APPEND writes, no lost or torn lines)"


@test
def truncate_and_sparse(d):
    p = os.path.join(d, "sparse")
    fd = os.open(p, os.O_CREAT | os.O_RDWR, 0o644)
    os.pwrite(fd, b"head", 0)
    os.pwrite(fd, b"tail", 1 << 30)
    st = os.fstat(fd)
    assert st.st_size == (1 << 30) + 4
    assert os.pread(fd, 4, 1 << 20) == b"\0" * 4
    assert os.lseek(fd, 0, os.SEEK_DATA) == 0
    hole = os.lseek(fd, 0, os.SEEK_HOLE)
    assert 0 < hole < 1 << 30, hole
    data = os.lseek(fd, hole, os.SEEK_DATA)
    assert data <= 1 << 30 and data > hole
    os.ftruncate(fd, 2)
    assert os.fstat(fd).st_size == 2 and os.pread(fd, 10, 0) == b"he"
    os.ftruncate(fd, 10)
    assert os.pread(fd, 10, 0) == b"he" + b"\0" * 8
    os.close(fd)


@test
def partial_writes_and_fd_consistency(d):
    p = os.path.join(d, "f")
    a = os.open(p, os.O_CREAT | os.O_RDWR, 0o644)
    b = os.open(p, os.O_RDWR)
    os.write(a, b"0123456789")
    os.pwrite(b, b"XY", 3)            # second fd sees and modifies the same file
    assert os.pread(a, 10, 0) == b"012XY56789"
    os.lseek(a, 0, os.SEEK_SET)
    assert os.read(a, 3) == b"012"    # per-fd offsets are independent
    assert os.lseek(b, 0, os.SEEK_CUR) == 0
    big = os.urandom(5 << 20)
    os.pwrite(a, big, 1000)           # unaligned large write
    assert os.pread(b, len(big), 1000) == big
    os.close(a)
    os.close(b)


@test
def mmap_shared_write(d):
    p = os.path.join(d, "m")
    with open(p, "wb") as f:
        f.write(b"\0" * 8192)
    fd = os.open(p, os.O_RDWR)
    m = mmap.mmap(fd, 8192, mmap.MAP_SHARED, mmap.PROT_READ | mmap.PROT_WRITE)
    m[100:105] = b"mmap!"
    m.flush()
    m.close()
    os.close(fd)
    with open(p, "rb") as f:
        assert f.read()[100:105] == b"mmap!"
    return "(MAP_SHARED write + msync visible via read)"


def _locker(p, q):
    fd = os.open(p, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        q.put("acquired")
    except BlockingIOError:
        q.put("blocked")
    try:
        fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 10, 0)
        q.put("acquired")
    except (BlockingIOError, PermissionError):
        q.put("blocked")


@test
def file_locking(d):
    p = os.path.join(d, "lock")
    open(p, "w").write("x" * 100)
    fd = os.open(p, os.O_RDWR)
    fcntl.flock(fd, fcntl.LOCK_EX)
    fcntl.lockf(fd, fcntl.LOCK_EX, 10, 0)
    q = mp.Queue()
    pr = mp.Process(target=_locker, args=(p, q))
    pr.start()
    pr.join()
    assert q.get() == "blocked" and q.get() == "blocked"
    os.close(fd)
    return "(flock + fcntl byte-range locks exclude other processes on this mount)"


@test
def executable_files(d):
    p = os.path.join(d, "run.sh")
    with open(p, "w") as f:
        f.write("#!/bin/sh\necho ran-$1\n")
    os.chmod(p, 0o755)
    assert subprocess.check_output([p, "ok"]).strip() == b"ran-ok"
    os.chmod(p, 0o644)
    try:
        subprocess.check_output([p])
        raise AssertionError("executed without x bit")
    except PermissionError:
        pass


@test
def symlinks_and_hardlinks(d):
    t = os.path.join(d, "target")
    open(t, "w").write("data")
    os.symlink("target", os.path.join(d, "sl"))
    os.link(t, os.path.join(d, "hl"))
    assert open(os.path.join(d, "sl")).read() == "data"
    assert os.stat(t).st_nlink == 2 and os.stat(t).st_ino == os.stat(os.path.join(d, "hl")).st_ino
    with open(os.path.join(d, "hl"), "a") as f:
        f.write("+")
    assert open(t).read() == "data+"
    assert stat.S_ISLNK(os.lstat(os.path.join(d, "sl")).st_mode)


@test
def directory_ops(d):
    os.makedirs(os.path.join(d, "a/b/c"))
    for i in range(1000):
        open(os.path.join(d, "a", f"f{i}"), "w").close()
    names = os.listdir(os.path.join(d, "a"))
    assert len(names) == 1001
    try:
        os.rmdir(os.path.join(d, "a"))
        raise AssertionError("rmdir of non-empty dir")
    except OSError as e:
        assert e.errno == errno.ENOTEMPTY
    os.rename(os.path.join(d, "a/b"), os.path.join(d, "b2"))
    assert os.path.isdir(os.path.join(d, "b2/c"))
    assert os.stat(os.path.join(d, "a")).st_nlink == 2  # b moved out


@test
def concurrent_writers_distinct_files(d):
    def w(i):
        with open(os.path.join(d, f"w{i}"), "wb") as f:
            for _ in range(64):
                f.write(bytes([i]) * 16384)
    ts = [threading.Thread(target=w, args=(i,)) for i in range(16)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    for i in range(16):
        b = open(os.path.join(d, f"w{i}"), "rb").read()
        assert b == bytes([i]) * (64 * 16384)


@test
def fsync_semantics(d):
    p = os.path.join(d, "synced")
    fd = os.open(p, os.O_CREAT | os.O_WRONLY, 0o644)
    os.write(fd, b"durable?")
    t = time.time()
    os.fsync(fd)
    dt = time.time() - t
    os.close(fd)
    return f"(fsync took {dt*1000:.1f} ms; cross-client visibility is checked by run-semantics.sh)"


fails = sum(1 for _, ok, _ in results if not ok)
print(f"{len(results) - fails}/{len(results)} passed")
sys.exit(fails)
