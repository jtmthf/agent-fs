#!/usr/bin/env bash
# Versioning-operation benchmarks: agentfs vs ZFS vs plain copies on ext4.
# Also compares moving a workspace to a new machine through S3:
#   ZFS:     zfs send | PUT to S3, then GET | zfs recv on the new machine
#   agentfs: checkpoint, then lazy cold attach on the new machine
# Runs in the privileged bench container:
#   docker compose -f deploy/docker-compose.yml --profile bench run --rm bench \
#     bash /src/benchmarks/versioning.sh
set -euo pipefail
source /src/benchmarks/run.sh   # targets, workloads, emit/measure (main is not run)
N=${N:-50}

# Signed S3 requests with curl (credentials exist only in this benchmark
# container, to give ZFS a fair S3 transport).
S3=http://s3:8333 S3B=zfs-send S3AUTH=(--aws-sigv4 "aws:amz:us-east-1:s3" --user agentfs:agentfs-secret)
s3put() { curl -sf "${S3AUTH[@]}" -T "$1" "$S3/$S3B/$2" >/dev/null; }
s3get() { curl -sf "${S3AUTH[@]}" -o "$2" "$S3/$S3B/$1"; }
curl -sf "${S3AUTH[@]}" -X PUT "$S3/$S3B" >/dev/null || true

workspace() ( # build the standard workspace in $1 (subshell: the workloads cd into it)
  w_clone "$1"; w_godeps "$1"; w_gobuild "$1"; w_pnpm "$1"
)
edit10() { # modify 10 files in $1
  for f in $(cd "$1/zustand/src" && ls *.ts | head -10); do echo "// edit $(date +%s%N)" >> "$1/zustand/src/$f"; done
}
p50() { sort -n | awk '{a[NR]=$1} END{print a[int((NR+1)/2)]}'; }
p99() { sort -n | awk '{a[NR]=$1} END{i=int(NR*0.99); if(i<1)i=1; print a[i]}'; }

cleanup_stale
seed

# ---------------- ZFS
log "=== zfs versioning"
setup_zfs
zfs create benchpool/ws
workspace /t/zfs/ws
FILES=$(find /t/zfs/ws -type f | wc -l)
emit zfs dataset - 0 "\"files\":$FILES,\"bytes\":$(du -sbx /t/zfs/ws | cut -f1)"
: > /tmp/lat; for i in $(seq 10); do s=$(now); zfs snapshot benchpool/ws@s$i; echo "$(since $s)" >> /tmp/lat; done
emit zfs snapshot p50 "$(p50 < /tmp/lat)" "\"n\":10"
: > /tmp/lat; for i in $(seq $N); do s=$(now); zfs clone benchpool/ws@s1 benchpool/br$i; echo "$(since $s)" >> /tmp/lat; done
emit zfs branch_create p50 "$(p50 < /tmp/lat)" "\"n\":$N,\"p99\":$(p99 < /tmp/lat)"
emit zfs branch_create_all - "$(awk "{s+=\$1} END{print s}" /tmp/lat)" "\"n\":$N"
edit10 /t/zfs/ws; zfs snapshot benchpool/ws@e1
EXTRA="" measure zfs diff_10_edits - zfs diff benchpool/ws@s1 benchpool/ws@e1
EXTRA="" measure zfs restore - zfs rollback -r benchpool/ws@s1
# Move to a new machine through S3: full send, then incremental.
s=$(now); zfs send benchpool/ws@s1 > /bench/full.zstream; t_send=$(since $s)
s=$(now); s3put /bench/full.zstream full.zstream; t_put=$(since $s)
emit zfs export_full_to_s3 - "$(awk -v a=$t_send -v b=$t_put 'BEGIN{print a+b}')" "\"bytes\":$(stat -c %s /bench/full.zstream),\"send_s\":$t_send,\"put_s\":$t_put"
edit10 /t/zfs/ws; zfs snapshot benchpool/ws@s2
s=$(now); zfs send -i @s1 benchpool/ws@s2 > /bench/inc.zstream; s3put /bench/inc.zstream inc.zstream
emit zfs export_incremental_to_s3 - "$(since $s)" "\"bytes\":$(stat -c %s /bench/inc.zstream)"
# "New machine": a fresh pool with an empty cache.
truncate -s 24G /bench/zfs2.img; Z2=$(losetup -f --show /bench/zfs2.img)
zpool create -f -O compression=lz4 -O atime=off -O mountpoint=/t/zfs2 newpool "$Z2"
drop_caches
s=$(now); s3get full.zstream /bench/dl.zstream; zfs recv newpool/ws < /bench/dl.zstream; git -C /t/zfs2/ws/fzf status --short >/dev/null
emit zfs restore_on_new_machine - "$(since $s)" "\"bytes_transferred\":$(stat -c %s /bench/dl.zstream),\"note\":\"full download + zfs recv + git status\""
zpool destroy -f newpool; losetup -d "$Z2"; rm -f /bench/zfs2.img /bench/*.zstream
teardown_zfs

# ---------------- agentfs
log "=== agentfs versioning"
setup_agentfs
workspace /t/agentfs
FILES=$(find /t/agentfs -type f | wc -l)
s=$(now); afs ctl checkpoint /t/agentfs --name base --json > /tmp/cp.json; t=$(since $s)
emit agentfs dataset - 0 "\"files\":$FILES,\"bytes\":$(du -sbx /t/agentfs | cut -f1)"
emit agentfs export_full_to_s3 - "$t" "\"bytes\":$(jq .commit.objects.stored_bytes /tmp/cp.json),\"note\":\"initial checkpoint: all data uploaded\""
: > /tmp/lat; for i in $(seq 10); do s=$(now); afs snapshot create "$AFS_FS" "s$i" >/dev/null; echo "$(since $s)" >> /tmp/lat; done
emit agentfs snapshot p50 "$(p50 < /tmp/lat)" "\"n\":10,\"note\":\"CLI process + RPC\""
: > /tmp/lat; for i in $(seq $N); do s=$(now); afs branch create "$AFS_FS" br$i --from base >/dev/null; echo "$(since $s)" >> /tmp/lat; done
emit agentfs branch_create p50 "$(p50 < /tmp/lat)" "\"n\":$N,\"p99\":$(p99 < /tmp/lat),\"note\":\"CLI process + RPC\""
emit agentfs branch_create_all - "$(awk "{s+=\$1} END{print s}" /tmp/lat)" "\"n\":$N"
edit10 /t/agentfs
s=$(now); afs ctl checkpoint /t/agentfs --name e1 --json > /tmp/cp.json; t=$(since $s)
emit agentfs export_incremental_to_s3 - "$t" "\"bytes\":$(jq .commit.objects.stored_bytes /tmp/cp.json),\"note\":\"incremental checkpoint (10 edited files)\""
EXTRA="" measure agentfs diff_10_edits - afs diff "$AFS_FS@base" e1
umnt /t/agentfs
EXTRA="" measure agentfs restore - afs restore "$AFS_FS" main base
rm -rf "$AFS_CACHE_DIR"/t-*; drop_caches
s=$(now); mnt "$AFS_FS@main" /t/agentfs checkpointed; git -C /t/agentfs/fzf status --short >/dev/null
emit agentfs restore_on_new_machine - "$(since $s)" "\"bytes_transferred\":$(afs_transfer | jq .fetched_bytes),\"note\":\"cold attach + git status (lazy)\""
umnt /t/agentfs

# ---------------- ext4 copy baseline
log "=== ext4 copy baseline"
setup_ext4
workspace /t/ext4/ws
EXTRA="" measure ext4 snapshot_by_copy - cp -a /t/ext4/ws /t/ext4/snap1
EXTRA="" measure ext4 branch_by_copy - cp -a /t/ext4/ws /t/ext4/br1
edit10 /t/ext4/ws
EXTRA="" measure ext4 diff_10_edits - bash -c 'diff -rq /t/ext4/snap1 /t/ext4/ws || true'
teardown_ext4
log "results: $JSONL"
