# Helpers sourced inside agent containers.
now() { date +%s.%N; }
since() { awk -v s="$1" -v e="$(date +%s.%N)" 'BEGIN{printf "%.3f", e-s}'; }
# mnt FS[@REF] DIR [MODE] [extra afs mount flags...]
mnt() {
  local target=$1 dir=$2 mode=${3:-checkpointed}; shift 3 || shift $#
  mkdir -p "$dir"; rm -f "/tmp/ready.$(basename "$dir")"
  afs mount "$target" "$dir" --mode "$mode" --ready-file "/tmp/ready.$(basename "$dir")" --allow-other "$@" 2>>"/tmp/mount.$(basename "$dir").log" &
  for i in $(seq 300); do [ -f "/tmp/ready.$(basename "$dir")" ] && return 0; sleep 0.05; done
  echo "mount of $target failed:"; cat "/tmp/mount.$(basename "$dir").log"; return 1
}
# umnt DIR: unmount (final checkpoint happens in the mount process)
umnt() {
  local pid i; pid=$(cat "/tmp/ready.$(basename "$1")")
  case "$PWD/" in "$1"/*) cd / ;; esac  # don't hold the mount busy
  kill -TERM "$pid"
  for i in $(seq 1200); do kill -0 "$pid" 2>/dev/null || return 0; sleep 0.05; done
  echo "umnt: mount process $pid did not exit within 60s"; return 1
}
# crash DIR: kill -9 the mount process (no final checkpoint, no lease release)
crash() {
  local pid; pid=$(cat "/tmp/ready.$(basename "$1")")
  kill -KILL "$pid"; umount -l "$1" 2>/dev/null || fusermount3 -uz "$1" 2>/dev/null || true
}
