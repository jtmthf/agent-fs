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
  local s; s=$(now)
  if ! ( "$@" ) >"$OUT/$t.$w.$p.out" 2>&1; then
    log "FAILED: $t $w $p (see $OUT/$t.$w.$p.out)"; tail -5 "$OUT/$t.$w.$p.out" >&2
    emit "$t" "$w" "$p" null '"error":true'; return 0
  fi
  emit "$t" "$w" "$p" "$(since "$s")" "${EXTRA:-}"
}
drop_caches() { sync; echo 3 > /proc/sys/vm/drop_caches; }

# ---------------------------------------------------------------- seeds
seed() {
  mkdir -p $SEED
  [ -d $SEED/fzf.git ] || git clone -q --mirror https://github.com/junegunn/fzf $SEED/fzf.git
  [ -d $SEED/zustand.git ] || git clone -q --mirror https://github.com/pmndrs/zustand $SEED/zustand.git
  if [ ! -d $SEED/gomod ]; then
    rm -rf /tmp/fzf && git clone -q $SEED/fzf.git /tmp/fzf
    (cd /tmp/fzf && GOMODCACHE=$SEED/gomod go mod download)
  fi
  if [ ! -d $SEED/pnpm-store ]; then
    rm -rf /tmp/z && git clone -q $SEED/zustand.git /tmp/z
    (cd /tmp/z && pnpm fetch --store-dir $SEED/pnpm-store >/dev/null)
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
  local s; s=$(now); umnt /t/agentfs; emit agentfs unmount_checkpoint - "$(since "$s")"
  rm -rf "$AFS_CACHE_DIR"/t-*; drop_caches
  mnt "$AFS_FS" /t/agentfs checkpointed
}
teardown_agentfs() { umnt /t/agentfs || true; }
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
  umnt /t/.lower; drop_caches
  ov_mount
}
teardown_overlay() { umount /t/overlay || true; umnt /t/.lower || true; umount /bench/up || true; rm -f /bench/upper.img; }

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
  local pid; pid=$(cat /tmp/ready.nbd); kill -TERM "$pid"
  while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
}
cold_nbd() {
  umount /t/nbd
  local s; s=$(now); nbd_detach; emit nbd detach_checkpoint - "$(since "$s")"
  rm -rf "$AFS_CACHE_DIR"/t-*; drop_caches
  nbd_attach; mount -o noatime $NBD_DEV /t/nbd
}
teardown_nbd() { umount /t/nbd || true; nbd_detach || true; }

# ---------------------------------------------------------------- workloads
w_clone()   { git clone -q --no-local $SEED/fzf.git "$1/fzf" && git clone -q --no-local $SEED/zustand.git "$1/zustand"; }
w_godeps()  { cp -a $SEED/gomod "$1/gomod"; }
w_gobuild() { cd "$1/fzf" && GOMODCACHE=$1/gomod GOCACHE=$1/gocache go build -o fzf .; }
w_gorebuild() { cd "$1/fzf" && echo "// $(date +%s%N)" >> src/core.go && GOMODCACHE=$1/gomod GOCACHE=$1/gocache go build -o fzf .; }
w_pnpm()    { cd "$1/zustand" && pnpm install --offline --frozen-lockfile --store-dir $SEED/pnpm-store --package-import-method copy --config.confirmModulesPurge=false >/dev/null; }
w_tsc()     { cd "$1/zustand" && ./node_modules/.bin/tsc --noEmit -p .; }
w_status()  { git -C "$1/fzf" status --short >/dev/null && git -C "$1/zustand" status --short >/dev/null; }
w_find()    { find "$1" -xdev | wc -l; }
w_stat()    { find "$1" -xdev -printf '%s %m %T@\n' | wc -l; }
w_rg()      { rg -uu -c 'function' "$1/zustand" "$1/fzf" | wc -l; }
w_readall() { find "$1/zustand/node_modules" -type f -print0 | xargs -0 cat | wc -c; }
w_small_create() { mkdir -p "$1/small" && for d in $(seq 0 99); do mkdir "$1/small/$d"; for f in $(seq 0 99); do printf '%01024d' $f > "$1/small/$d/$f"; done; done; }
w_small_stat()   { find "$1/small" -type f -printf '%s\n' | wc -l; }
w_small_delete() { rm -rf "$1/small"; }
w_fio_write() { fio --name=w --directory="$1" --filename=fio.dat --rw=write --bs=1M --size=1G --end_fsync=1 --output-format=json > "$OUT/fio.$2.write.json"; }
w_fio_read()  { fio --name=r --directory="$1" --filename=fio.dat --rw=read --bs=1M --size=1G --output-format=json > "$OUT/fio.$2.read.json"; }
w_fio_rand()  { fio --name=rr --directory="$1" --filename=fio.dat --rw=randread --bs=4k --size=1G --runtime=15 --time_based --output-format=json > "$OUT/fio.$2.randread.json"; }

files_and_bytes() { echo "\"files\":$(find "$1" -xdev -type f | wc -l),\"bytes\":$(du -sbx "$1" | cut -f1)"; }

run_target() {
  local T=$1 D=/t/$1
  log "=== $T"
  setup_$T
  EXTRA="" measure $T clone write w_clone $D
  EXTRA="" measure $T go_deps_copy write w_godeps $D
  EXTRA="" measure $T go_build write w_gobuild $D
  EXTRA="" measure $T pnpm_install write w_pnpm $D
  EXTRA="" measure $T tsc compile w_tsc $D
  EXTRA="" measure $T go_rebuild_incremental write w_gorebuild $D
  emit $T dataset - 0 "$(files_and_bytes $D)"
  for i in $(seq $REPS); do
    EXTRA="\"rep\":$i" measure $T git_status warm w_status $D
    EXTRA="\"rep\":$i" measure $T find warm w_find $D
    EXTRA="\"rep\":$i" measure $T stat_all warm w_stat $D
    EXTRA="\"rep\":$i" measure $T rg warm w_rg $D
    EXTRA="\"rep\":$i" measure $T tsc warm w_tsc $D
  done
  for w in git_status:w_status find:w_find stat_all:w_stat rg:w_rg read_node_modules:w_readall tsc:w_tsc go_build:w_gobuild; do
    cold_$T
    EXTRA="" measure $T ${w%%:*} cold ${w#*:} $D
    [ $T = agentfs ] && emit agentfs ${w%%:*}_transfer cold 0 "\"transfer\":$(afs_transfer)"
  done
  EXTRA="" measure $T small_create_10k write w_small_create $D
  EXTRA="" measure $T small_stat_10k warm w_small_stat $D
  EXTRA="" measure $T small_delete_10k write w_small_delete $D
  EXTRA="" measure $T fio_seq_write_1g write w_fio_write $D $T
  cold_$T
  EXTRA="" measure $T fio_seq_read_1g cold w_fio_read $D $T
  EXTRA="" measure $T fio_seq_read_1g warm w_fio_read $D $T
  cold_$T
  EXTRA="" measure $T fio_randread_4k cold w_fio_rand $D $T
  rm -f $D/fio.dat
  teardown_$T
}

seed
for T in $TARGETS; do run_target $T; done
log "results: $JSONL"
