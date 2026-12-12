#!/usr/bin/env bash
# Runs pjdfstest against an agentfs FUSE mount inside the agent container,
# then checks that the resulting tree survives checkpoint + cold remount
# with identical metadata. Usage (from deploy/):
#   docker compose run --rm agent bash /src/tests/posix/run-pjdfstest.sh [mode]
set -euo pipefail
MODE=${1:-checkpointed}
OUT=${OUT:-/src/tests/posix/results}
mkdir -p "$OUT"
cd /tmp
[ -d pjdfstest ] || git clone -q https://github.com/pjd/pjdfstest
cd pjdfstest
REV=$(git log -1 --format="%h %cs")
[ -x pjdfstest ] || { autoreconf -ifs >/dev/null 2>&1 && ./configure -q >/dev/null && make -s pjdfstest >/dev/null 2>&1; }
FS=pjd-$MODE-$(date +%s)
afs create "$FS" >/dev/null
mkdir -p /mnt/p
start_mount() {
  rm -f /tmp/ready
  afs mount "$1" /mnt/p --mode "$2" --ready-file /tmp/ready --allow-other 2>>/tmp/mount.log &
  for i in $(seq 100); do [ -f /tmp/ready ] && return; sleep 0.1; done
  echo "mount failed"; cat /tmp/mount.log; exit 1
}
stop_mount() { kill -TERM "$(cat /tmp/ready)"; while mountpoint -q /mnt/p; do sleep 0.1; done; sleep 0.5; }

start_mount "$FS" "$MODE"
LOG="$OUT/pjdfstest-$MODE.txt"
{
  echo "# pjdfstest $REV on agentfs ($MODE mode), kernel $(uname -r), $(date -u +%FT%TZ)"
  (cd /mnt/p && prove -r /tmp/pjdfstest/tests 2>&1) || true
} > "$LOG"
grep -E "^Files=|^Result" "$LOG"

# Persistence check: leave a varied tree, checkpoint, cold remount, compare.
cd /mnt/p
mkdir -p keep/sub && echo data > keep/f && chmod 0750 keep/sub && ln -s ../f keep/sub/l && ln keep/f keep/hard
mkfifo keep/fifo && setfattr -n user.tag -v x keep/f && touch -a -d @1700000000 keep/f && chmod 0000 keep/hard
truncate -s 1G keep/sparse && printf tail >> keep/sparse
manifest() { (cd /mnt/p && find . -printf '%p %y %m %U %G %s %n %T@ %A@ %l\n' | sort; getfattr -R -d keep 2>/dev/null | sort; sha256sum keep/f keep/sparse); }
manifest > /tmp/before
cd /
stop_mount
rm -rf "$AFS_CACHE_DIR"/t-*
start_mount "$FS" immutable
manifest > /tmp/after
stop_mount
if diff /tmp/before /tmp/after > /tmp/persist.diff; then
  echo "persistence: OK ($(wc -l < /tmp/before) entries identical after checkpoint + cold remount)" | tee -a "$LOG"
else
  echo "persistence: MISMATCH" | tee -a "$LOG"; head -40 /tmp/persist.diff | tee -a "$LOG"; exit 1
fi
