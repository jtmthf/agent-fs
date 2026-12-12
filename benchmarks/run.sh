#!/usr/bin/env bash
# Developer-workload benchmarks: the same workloads on ext4, ZFS and agentfs.
# Runs inside the privileged `bench` container (see benchmarks/README.md):
#   docker compose -f deploy/docker-compose.yml --profile bench run --rm bench \
#     bash /src/benchmarks/run.sh
# Env: TARGETS (default "ext4 zfs agentfs"), OUT, REPS (warm repetitions),
#      LABEL (free text recorded with each result, e.g. "s3-latency=20ms").
set -euo pipefail
source /src/tests/lib.sh
TARGETS=${TARGETS:-"ext4 zfs agentfs"}
REPS=${REPS:-3}
LABEL=${LABEL:-default}
RUN=$(date +%Y%m%d-%H%M%S)
OUT=${OUT:-/src/benchmarks/results/raw/$RUN}
mkdir -p "$OUT" /t
JSONL="$OUT/results.jsonl"
SEED=/seed
export GOFLAGS=-modcacherw GOTOOLCHAIN=local

log() { printf '%s %s\n' "$(date +%T)" "$*" >&2; }
emit() { # target workload phase seconds [extra json fields]
  local extra=${5:-}
  printf '{"run":"%s","label":"%s","target":"%s","workload":"%s","phase":"%s","seconds":%s%s}\n' \
    "$RUN" "$LABEL" "$1" "$2" "$3" "$4" "${extra:+,$extra}" | tee -a "$JSONL" >&2
}
# measure T WORKLOAD PHASE CMD...: run CMD in a subshell, emit its wall time.
measure() {
  local t=$1 w=$2 p=$3; shift 3
  local s rc=0 pid wd; s=$(now)
  # Watchdog: a stalled backend fails this row instead of hanging the run
  # (a JuiceFS retry loop against a failing S3 once stalled a run for hours).
  ( "$@" ) >"$OUT/$t.$w.$p.out" 2>&1 & pid=$!
  ( sleep "${WORKLOAD_TIMEOUT:-900}"; echo "TIMEOUT after ${WORKLOAD_TIMEOUT:-900}s" >>"$OUT/$t.$w.$p.out"
    pkill -TERM -P $pid; kill -TERM $pid ) >/dev/null 2>&1 & wd=$!
  wait $pid || rc=$?
  kill $wd 2>/dev/null || true; wait $wd 2>/dev/null || true
  if [ $rc -ne 0 ]; then
    log "FAILED: $t $w $p (see $OUT/$t.$w.$p.out)"; tail -5 "$OUT/$t.$w.$p.out" >&2
    emit "$t" "$w" "$p" null '"error":true'; return 0
  fi
  emit "$t" "$w" "$p" "$(since "$s")" "${EXTRA:-}"
}
drop_caches() { sync; echo 3 > /proc/sys/vm/drop_caches; }

# Resource accounting. daemon_acct PID adds the CPU time and peak RSS of
# a filesystem daemon (FUSE/NBD/JuiceFS process) before it exits.
DAEMON_TICKS=0; DAEMON_RSS=0
daemon_acct() {
  local pid=$1; [ -n "$pid" ] && [ -r /proc/$pid/stat ] || return 0
  local t; t=$(awk '{print $14+$15}' /proc/$pid/stat)
  local r; r=$(awk '/VmHWM/{print $2}' /proc/$pid/status)
  DAEMON_TICKS=$((DAEMON_TICKS + t)); [ "${r:-0}" -gt "$DAEMON_RSS" ] && DAEMON_RSS=$r; return 0
}
server_stats() { curl -sf "${AFS_SERVER}/debug/stats" | jq -c '.counters' 2>/dev/null || echo '{}'; }
acct_begin() { DAEMON_TICKS=0; DAEMON_RSS=0; STATS0=$(server_stats); }
acct_end() { # target
  local s1; s1=$(server_stats)
  local d; d=$(jq -n --argjson a "$STATS0" --argjson b "$s1" '
    def sum(o; p): [o | to_entries[] | select(.key|startswith(p)) | .value] | add // 0;
    {db_tx: (sum($b; "agentfs_meta_transactions") - sum($a; "agentfs_meta_transactions")),
     obj_requests: (sum($b; "agentfs_object_requests") - sum($a; "agentfs_object_requests")),
     obj_bytes_read: (sum($b; "agentfs_object_bytes_read") - sum($a; "agentfs_object_bytes_read")),
     obj_bytes_written: (sum($b; "agentfs_object_bytes_written") - sum($a; "agentfs_object_bytes_written"))}')
  local cache=null cpu=null rss=null
  [ -d "$AFS_CACHE_DIR" ] && cache=$(du -sb "$AFS_CACHE_DIR" | cut -f1)
  [ -d /cache/jfs ] && [ "$1" = juicefs ] && cache=$(du -sb /cache/jfs | cut -f1)
  if [ "$DAEMON_TICKS" -gt 0 ]; then cpu=$(awk -v t=$DAEMON_TICKS -v h=$(getconf CLK_TCK) 'BEGIN{printf "%.1f", t/h}'); rss=$DAEMON_RSS; fi
  if [ "$1" = ext4 ] || [ "$1" = zfs ]; then d='{}'; cache=null; fi
  [ "$1" = juicefs ] && d='{}'   # JuiceFS talks to PostgreSQL/S3 directly, not via afs-server
  local f; f=$(jq -cn --argjson d "$d" --argjson cpu "$cpu" --argjson rss "$rss" --argjson cache "$cache" \
    '$d + {daemon_cpu_s: $cpu, daemon_rss_kb: $rss, cache_bytes: $cache}' | sed 's/^{//; s/}$//')
  emit "$1" accounting - 0 "$f"
}

# ---------------------------------------------------------------- seeds
seed() {
  mkdir -p $SEED
  [ -d $SEED/fzf.git ] || git clone -q --mirror https://github.com/junegunn/fzf $SEED/fzf.git
  [ -d $SEED/zustand.git ] || git clone -q --mirror https://github.com/pmndrs/zustand $SEED/zustand.git
  if [ ! -d $SEED/gomod ]; then
    rm -rf /tmp/fzf && git clone -q $SEED/fzf.git /tmp/fzf
    (cd /tmp/fzf && GOMODCACHE=$SEED/gomod go mod download)
  fi
  if [ ! -d $SEED/pnpm-cache ]; then
    rm -rf /tmp/z $SEED/pnpm-store && git clone -q $SEED/zustand.git /tmp/z
    (cd /tmp/z && pnpm fetch $PNPM_OPTS >/dev/null)
  fi
  git -C $SEED/fzf.git log -1 --format='seed fzf %h %cs' >&2
  git -C $SEED/zustand.git log -1 --format='seed zustand %h %cs' >&2
}

# ---------------------------------------------------------------- targets
# Each target provides: setup (empty fs at /t/$T), cold (drop every cache
# while keeping the data), teardown.
AFS_FS=""
setup_ext4() {
  truncate -s 24G /bench/ext4.img && mkfs.ext4 -q -F /bench/ext4.img
  mkdir -p /t/ext4 && mount -o loop,noatime /bench/ext4.img /t/ext4
}
cold_ext4() { umount /t/ext4; drop_caches; mount -o loop,noatime /bench/ext4.img /t/ext4; }
teardown_ext4() { umount /t/ext4 || true; rm -f /bench/ext4.img; }

ZDEV=""
setup_zfs() {
  truncate -s 24G /bench/zfs.img; ZDEV=$(losetup -f --show /bench/zfs.img)
  zpool create -f -O compression=lz4 -O atime=off -O mountpoint=/t/zfs benchpool "$ZDEV"
}
cold_zfs() { zpool export benchpool; drop_caches; zpool import -d "$ZDEV" benchpool; }
teardown_zfs() { zpool destroy -f benchpool || true; losetup -d "$ZDEV" || true; rm -f /bench/zfs.img; }

setup_agentfs() {
  AFS_FS=bench-$RUN-$RANDOM
  afs create "$AFS_FS" >/dev/null
  rm -rf "$AFS_CACHE_DIR"/t-*
  mnt "$AFS_FS" /t/agentfs checkpointed
}
cold_agentfs() {
  # The unmount publishes a final checkpoint; then the next mount starts
  # with an empty local cache and empty kernel caches.
  daemon_acct "$(cat /tmp/ready.agentfs)"
  local s; s=$(now); umnt /t/agentfs; emit agentfs unmount_checkpoint - "$(since "$s")"
  rm -rf "$AFS_CACHE_DIR"/t-*; drop_caches
  mnt "$AFS_FS" /t/agentfs checkpointed
}
teardown_agentfs() { daemon_acct "$(cat /tmp/ready.agentfs)"; umnt /t/agentfs || true; }
afs_transfer() { afs ctl stats /t/agentfs | jq -c '.transfer'; }

# Experiment B: overlayfs with a local upper layer (on ext4) over a
# read-only agentfs mount of the branch head. "cold" publishes the upper
# layer as a commit (overlay-commit), then remounts everything empty.
OV_FS=""
setup_overlay() {
  OV_FS=bench-ov-$RUN-$RANDOM
  afs create "$OV_FS" >/dev/null
  truncate -s 24G /bench/upper.img && mkfs.ext4 -q -F /bench/upper.img
  mkdir -p /bench/up && mount -o loop,noatime /bench/upper.img /bench/up
  ov_mount
}
ov_mount() {
  rm -rf /bench/up/upper /bench/up/work; mkdir -p /bench/up/upper /bench/up/work /t/overlay
  rm -rf "$AFS_CACHE_DIR"/t-*
  mnt "$OV_FS" /t/.lower immutable
  mount -t overlay overlay -o lowerdir=/t/.lower,upperdir=/bench/up/upper,workdir=/bench/up/work,index=off,metacopy=off /t/overlay
}
cold_overlay() {
  umount /t/overlay
  local s; s=$(now)
  afs overlay-commit /bench/up/upper "$OV_FS" --json > "$OUT/overlay-commit.$(date +%s).json"
  emit overlay overlay_commit - "$(since "$s")" "\"published\":$(jq -c '{files, bytes, whiteouts}' "$(ls -t "$OUT"/overlay-commit.*.json | head -1)")"
  daemon_acct "$(cat /tmp/ready..lower)"; umnt /t/.lower; drop_caches
  ov_mount
}
teardown_overlay() { umount /t/overlay || true; daemon_acct "$(cat /tmp/ready..lower)"; umnt /t/.lower || true; umount /bench/up || true; rm -f /bench/upper.img; }

# Experiment C: ext4 on an NBD block device whose disk image lives in
# agentfs (fixed 256 KiB chunks). "cold" disconnects (final checkpoint),
# clears caches and reattaches the image.
NBD_FS=""; NBD_DEV=/dev/nbd0
setup_nbd() {
  NBD_FS=bench-nbd-$RUN-$RANDOM
  afs create "$NBD_FS" --chunker fixed:256K >/dev/null
  rm -rf "$AFS_CACHE_DIR"/t-*
  nbd_attach
  mkfs.ext4 -q -F -E lazy_itable_init=1,lazy_journal_init=1,nodiscard $NBD_DEV
  mkdir -p /t/nbd && mount -o noatime $NBD_DEV /t/nbd
}
nbd_attach() {
  rm -f /tmp/ready.nbd
  afs nbd "$NBD_FS" --device $NBD_DEV --size 24G --ready-file /tmp/ready.nbd 2>>/tmp/nbd.log &
  for i in $(seq 200); do [ -f /tmp/ready.nbd ] && return 0; sleep 0.05; done
  cat /tmp/nbd.log; return 1
}
nbd_detach() {
  local pid; pid=$(cat /tmp/ready.nbd); daemon_acct "$pid"; kill -TERM "$pid"
  while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
}
cold_nbd() {
  umount /t/nbd
  local s; s=$(now); nbd_detach; emit nbd detach_checkpoint - "$(since "$s")"
  rm -rf "$AFS_CACHE_DIR"/t-*; drop_caches
  nbd_attach; mount -o noatime $NBD_DEV /t/nbd
}
# JuiceFS (reference implementation) on the same PostgreSQL and S3. Needs
# the "juicefs" database (created by benchmarks/README.md instructions).
JFS_VER=1.4.2
JFS_META="postgres://agentfs:agentfs@postgres:5432/juicefs?sslmode=disable"
jfs() { $SEED/juicefs "$@"; }
setup_juicefs() {
  [ -x $SEED/juicefs ] || curl -sfL https://github.com/juicedata/juicefs/releases/download/v$JFS_VER/juicefs-$JFS_VER-linux-$(dpkg --print-architecture).tar.gz | tar -xz -C $SEED juicefs
  # The metadata DB holds one volume; destroy any left by an earlier run
  # (also deletes its objects) so format starts clean.
  local u; u=$(jfs status "$JFS_META" 2>/dev/null | jq -r '.Setting.UUID // empty' || true)
  [ -n "$u" ] && { jfs destroy --yes --force "$JFS_META" "$u" >/tmp/jfs-destroy.log 2>&1 || cat /tmp/jfs-destroy.log; }
  jfs format --storage s3 --bucket http://s3:8333/jfs-$RUN --access-key agentfs --secret-key agentfs-secret --trash-days 0 "$JFS_META" jfs$RUN >/tmp/jfs-format.log 2>&1 \
    || { tail -3 /tmp/jfs-format.log; return 1; }
  jfs_mount
}
jfs_mount() {
  rm -rf /cache/jfs; mkdir -p /t/juicefs
  jfs mount -d --cache-dir /cache/jfs --cache-size 20480 --log /tmp/jfs.log "$JFS_META" /t/juicefs >/dev/null 2>&1
  for i in $(seq 100); do mountpoint -q /t/juicefs && return 0; sleep 0.1; done; tail /tmp/jfs.log; return 1
}
# juicefs mount -d leaves a supervisor and a worker; account the worker (largest RSS).
jfs_pid() { for p in $(pgrep -f 'juicefs mount'); do echo "$(awk '/VmRSS/{print $2}' /proc/$p/status 2>/dev/null || echo 0) $p"; done | sort -n | tail -1 | cut -d' ' -f2; }
jfs_umount() { daemon_acct "$(jfs_pid)"; jfs umount /t/juicefs >/dev/null 2>&1 || umount -l /t/juicefs; sleep 0.5; }
cold_juicefs() { local s; s=$(now); jfs_umount; emit juicefs unmount - "$(since "$s")"; drop_caches; jfs_mount; }
teardown_juicefs() {
  jfs_umount
  local uuid; uuid=$(jfs status "$JFS_META" 2>/dev/null | jq -r .Setting.UUID)
  jfs destroy --yes "$JFS_META" "$uuid" >/dev/null 2>&1 || true
}

teardown_nbd() { umount /t/nbd || true; nbd_detach || true; }

# ---------------------------------------------------------------- workloads
w_clone()   { git clone -q --no-local $SEED/fzf.git "$1/fzf" && git clone -q --no-local $SEED/zustand.git "$1/zustand"; }
w_godeps()  { cp -a $SEED/gomod "$1/gomod"; }
w_gobuild() { cd "$1/fzf" && GOMODCACHE=$1/gomod GOCACHE=$1/gocache go build -o fzf .; }
w_gorebuild() { cd "$1/fzf" && echo "// $(date +%s%N)" >> src/core.go && GOMODCACHE=$1/gomod GOCACHE=$1/gocache go build -o fzf .; }
# pnpm store and metadata cache live in the seed volume; pm-on-fail=ignore
# stops pnpm from trying to download the exact pnpm version the repo pins.
PNPM_OPTS="--store-dir $SEED/pnpm-store --config.cache-dir=$SEED/pnpm-cache --config.pm-on-fail=ignore"
w_pnpm()    { cd "$1/zustand" && pnpm install --offline --frozen-lockfile $PNPM_OPTS --package-import-method copy --config.confirmModulesPurge=false >/dev/null; }
w_tsc()     { cd "$1/zustand" && ./node_modules/.bin/tsc --noEmit -p .; }
w_status()  { git -C "$1/fzf" status --short >/dev/null && git -C "$1/zustand" status --short >/dev/null; }
w_find()    { find "$1" -xdev | wc -l; }
w_stat()    { find "$1" -xdev -printf '%s %m %T@\n' | wc -l; }
w_rg()      { rg -uu -c 'function' "$1/zustand" "$1/fzf" | wc -l; }
w_readall() { find "$1/zustand/node_modules" -type f -print0 | xargs -0 cat | wc -c; }
w_small_create() { mkdir -p "$1/small" && for d in $(seq 0 99); do mkdir "$1/small/$d"; for f in $(seq 0 99); do printf '%01024d' $f > "$1/small/$d/$f"; done; done; }
w_small_stat()   { find "$1/small" -type f -printf '%s\n' | wc -l; }
w_small_delete() { rm -rf "$1/small"; }
# --refill_buffers: fresh random data for every block. By default fio
# reuses one buffer (only scrambling its start), which deduplicating
# targets store once and non-deduplicating ones store in full.
w_fio_write() { fio --name=w --directory="$1" --filename=fio.dat --rw=write --bs=1M --size=1G --end_fsync=1 --refill_buffers --output-format=json > "$OUT/fio.$2.write.json"; }
w_fio_read()  { fio --name=r --directory="$1" --filename=fio.dat --rw=read --bs=1M --size=1G --output-format=json > "$OUT/fio.$2.read${3:+.$3}.json"; }
w_fio_rand()  { fio --name=rr --directory="$1" --filename=fio.dat --rw=randread --bs=4k --size=1G --runtime=15 --time_based --output-format=json > "$OUT/fio.$2.randread.json"; }

w_checkout() { cd "$1/zustand" && git checkout -q HEAD~100 && git checkout -q -; }
w_gitdiff() { git -C "$1/fzf" diff HEAD~20 --stat >/dev/null && git -C "$1/zustand" diff HEAD~50 --stat >/dev/null; }
w_rename()  { cd "$1/small" && for d in $(seq 0 99); do for f in $(seq 0 99); do mv "$d/$f" "$d/r$f"; done; done; }
w_concurrent_rg() { for i in $(seq 8); do rg -uu -c 'export' "$1/zustand/node_modules" >/dev/null & done; wait; }
w_partial_update() { for i in $(seq 100); do dd if=/dev/urandom of="$1/fio.dat" bs=4k count=1 seek=$(( (i * 2654435761) % 262144 )) conv=notrunc status=none; done; sync "$1/fio.dat"; }

# Apparent sizes summed per file: du -x would skip overlay files that report
# the lower layer's device.
files_and_bytes() { find "$1" -xdev -type f -printf '%s\n' | awk '{n++; b+=$1} END {printf "\"files\":%d,\"bytes\":%d", n, b}'; }

run_target() {
  local T=$1 D=/t/$1
  log "=== $T"
  acct_begin
  setup_$T
  EXTRA="" measure $T clone write w_clone $D
  EXTRA="" measure $T go_deps_copy write w_godeps $D
  EXTRA="" measure $T go_build write w_gobuild $D
  EXTRA="" measure $T pnpm_install write w_pnpm $D
  EXTRA="" measure $T tsc compile w_tsc $D
  EXTRA="" measure $T go_rebuild_incremental write w_gorebuild $D
  EXTRA="" measure $T git_checkout write w_checkout $D
  emit $T dataset - 0 "$(files_and_bytes $D)"
  for i in $(seq $REPS); do
    EXTRA="\"rep\":$i" measure $T git_status warm w_status $D
    EXTRA="\"rep\":$i" measure $T find warm w_find $D
    EXTRA="\"rep\":$i" measure $T stat_all warm w_stat $D
    EXTRA="\"rep\":$i" measure $T rg warm w_rg $D
    EXTRA="\"rep\":$i" measure $T tsc warm w_tsc $D
    EXTRA="\"rep\":$i" measure $T git_diff warm w_gitdiff $D
    EXTRA="\"rep\":$i" measure $T concurrent_rg_8 warm w_concurrent_rg $D
  done
  for w in git_status:w_status find:w_find stat_all:w_stat rg:w_rg read_node_modules:w_readall tsc:w_tsc go_build:w_gobuild; do
    cold_$T
    EXTRA="" measure $T ${w%%:*} cold ${w#*:} $D
    [ $T = agentfs ] && emit agentfs ${w%%:*}_transfer cold 0 "\"transfer\":$(afs_transfer)"
  done
  EXTRA="" measure $T small_create_10k write w_small_create $D
  EXTRA="" measure $T small_stat_10k warm w_small_stat $D
  EXTRA="" measure $T rename_10k write w_rename $D
  EXTRA="" measure $T small_delete_10k write w_small_delete $D
  EXTRA="" measure $T fio_seq_write_1g write w_fio_write $D $T
  cold_$T
  EXTRA="" measure $T fio_seq_read_1g cold w_fio_read $D $T cold
  EXTRA="" measure $T fio_seq_read_1g warm w_fio_read $D $T
  cold_$T
  EXTRA="" measure $T fio_randread_4k cold w_fio_rand $D $T
  EXTRA="" measure $T large_file_partial_update write w_partial_update $D
  if [ $T = agentfs ]; then
    s=$(now); afs ctl checkpoint /t/agentfs --json > "$OUT/partial-cp.json"
    emit agentfs partial_update_checkpoint - "$(since "$s")" "\"objects\":$(jq .commit.objects.objects "$OUT/partial-cp.json"),\"stored_bytes\":$(jq .commit.objects.stored_bytes "$OUT/partial-cp.json")"
  fi
  rm -f $D/fio.dat
  teardown_$T
  acct_end $T
}

# Pools, loop devices and NBD connections are kernel-global: clear any
# left behind by an interrupted run.
cleanup_stale() {
  for p in benchpool newpool; do zpool destroy -f $p 2>/dev/null || true; done
  for d in /dev/nbd0 /dev/nbd1; do nbd-client -d $d >/dev/null 2>&1 || true; done
  losetup -a 2>/dev/null | grep -E '/bench/' | cut -d: -f1 | xargs -r -n1 losetup -d 2>/dev/null || true
  rm -f /bench/*.img
}

main() {
  cleanup_stale
  seed
  for T in $TARGETS; do run_target $T; done
  log "results: $JSONL"
}
[[ "${BASH_SOURCE[0]}" == "$0" ]] && main "$@"
true
