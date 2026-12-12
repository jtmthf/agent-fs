#!/usr/bin/env bash
# End-to-end acceptance scenario (spec §22). Every step marked [client X]
# runs in a fresh container: a separate client with its own empty cache and
# only an API token. Run from the repo root with the compose stack up:
#   AGENTFS_GC_GRACE=90s AGENTFS_MAX_COMMIT_AGE=60s AGENTFS_LEASE_TTL=10s \
#     docker compose -f deploy/docker-compose.yml --profile server up -d
#   tests/acceptance/acceptance.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
COMPOSE="docker compose -f deploy/docker-compose.yml"
FS=accept-$(date +%s)
REPO=${REPO:-https://github.com/junegunn/fzf}
OUT=tests/acceptance/results
mkdir -p "$OUT"
LOG="$OUT/acceptance-$(date +%Y%m%d-%H%M%S).log"
RES=$(mktemp)
exec > >(tee "$LOG") 2>&1

step() { printf '\n=== %s\n' "$*"; }
# client NAME SCRIPT: run SCRIPT in a fresh agent container.
client() {
  local name=$1; shift
  echo "--- [client $name] (new container, empty cache)"
  $COMPOSE run --rm -T -e FS="$FS" -e REPO="$REPO" agent bash -c "set -euo pipefail; source /src/tests/lib.sh; $*" 2>&1 \
    | grep -v -E "Container agentfs-agent-run|^\s*$" | tee -a "$RES.raw"
}
afs() { $COMPOSE run --rm -T agent afs "$@" 2>&1 | grep -v "Container agentfs-agent-run"; }
result() { grep -h "^RESULT " "$RES.raw" | sed 's/^RESULT //'; }

step "1. Create a filesystem"
afs create "$FS"

step "2. Mount it, clone a repository into it, build it, checkpoint"
client A '
t=$(now); mnt $FS /mnt/ws checkpointed; echo "RESULT mount_new_fs_s=$(since $t)"
cd /mnt/ws
t=$(now); git clone -q $REPO repo; echo "RESULT git_clone_s=$(since $t)"
cd repo; git log -1 --format="cloned %h %s"
export GOMODCACHE=/mnt/ws/.gomod GOFLAGS=-modcacherw GOCACHE=/tmp/gocache
t=$(now); go build -o fzf . ; echo "RESULT go_build_cold_s=$(since $t)"
./fzf --version
du -sh /mnt/ws | sed "s/^/workspace size: /"
cd /
t=$(now); afs ctl checkpoint /mnt/ws --name built | jq -c "{snapshot: .snapshot.name, files: .commit.files_flushed, objects: .commit.objects.objects, packs: .commit.objects.packs, stored: .commit.objects.stored_bytes}"
echo "RESULT checkpoint_s=$(since $t)"
umnt /mnt/ws
'

step "3. Unmount done; mount the snapshot on a different client with a cold cache (lazy reads)"
client B '
t=$(now); mnt $FS@built /mnt/snap immutable; echo "RESULT cold_mount_snapshot_s=$(since $t)"
afs ctl stats /mnt/snap | jq -c "{after_mount: .transfer}"
cd /mnt/snap/repo
t=$(now); ls >/dev/null; head -c 200 main.go >/dev/null; echo "RESULT first_read_s=$(since $t)"
./fzf --version
t=$(now); git status --short | head -5; echo "RESULT git_status_cold_s=$(since $t)"
t=$(now); git status --short >/dev/null; echo "RESULT git_status_warm_s=$(since $t)"
cd /
afs ctl stats /mnt/snap | jq -c "{tree_logical: .tree.LogicalBytes, transfer: .transfer}"
fetched=$(afs ctl stats /mnt/snap | jq .transfer.fetched_bytes); total=$(afs ctl stats /mnt/snap | jq .tree.LogicalBytes)
echo "RESULT lazy_fetched_bytes=$fetched"; echo "RESULT snapshot_logical_bytes=$total"
awk -v f=$fetched -v t=$total "BEGIN{printf \"fetched %.1f%% of the snapshot (git status + one binary run)\n\", 100*f/t}"
if touch /mnt/snap/x 2>/dev/null; then echo "FAIL: snapshot mount is writable"; exit 1; else echo "snapshot mount is read-only: ok"; fi
umnt /mnt/snap
'

step "4. Create two branches from the snapshot"
afs branch create "$FS" exp-a --from built
afs branch create "$FS" exp-b --from built

step "5. Modify both branches differently on two concurrent clients, and build each"
build_branch() { # $1 = branch, $2 = client
  client "$2" "
mnt \$FS@$1 /mnt/$1 checkpointed
cd /mnt/$1/repo
sed -i 's/^var version = .*/var version = \"$1\"/' main.go
echo '// change made on $1' >> README.md
export GOMODCACHE=/mnt/$1/.gomod GOFLAGS=-modcacherw GOCACHE=/tmp/gocache
t=\$(now); go build -o fzf . ; echo \"RESULT go_build_$1_s=\$(since \$t)\"
echo \"$1 binary reports: \$(./fzf --version)\"
cd /
afs ctl checkpoint /mnt/$1 --name $1-built | jq -c '{snapshot: .snapshot.name, files: .commit.files_flushed, objects: .commit.objects.objects, dedup_hits: .commit.objects.dedup_hits}'
umnt /mnt/$1
"
}
build_branch exp-a C & PA=$!
build_branch exp-b D & PB=$!
wait $PA; wait $PB

step "6. Verify isolation through the API"
for ref in built exp-a exp-b main; do
  printf '%-6s %s\n' "$ref" "$(afs cat "$FS@$ref:/repo/main.go" | grep '^var version')"
done
a=$(afs cat "$FS@exp-a:/repo/main.go" | grep '^var version'); b=$(afs cat "$FS@exp-b:/repo/main.go" | grep '^var version')
base=$(afs cat "$FS@built:/repo/main.go" | grep '^var version')
[ "$a" = 'var version = "exp-a"' ] && [ "$b" = 'var version = "exp-b"' ] && [ "$base" != "$a" ] && [ "$base" != "$b" ] && echo "isolation: ok"

step "7. Diff the branches; detect conflicts; promote one"
afs diff "$FS@exp-a" exp-b --ignore-mtime
afs conflicts "$FS" built exp-a exp-b
afs promote "$FS" exp-a --to main --expected-head built
afs branch list "$FS"

step "8. Read the promoted result through the API"
afs cat "$FS@main:/repo/main.go" | grep '^var version'
afs grep "$FS@main:/repo" 'change made on'

step "9. Destroy the client and recreate it: a new client sees the promoted state and runs its binary"
client E '
mnt $FS@main /mnt/ws checkpointed
echo "main binary reports: $(/mnt/ws/repo/fzf --version)"
umnt /mnt/ws
'

step "10. Crash recovery: write, checkpoint, write more, kill -9 the client"
client F '
mnt $FS@main /mnt/ws checkpointed
echo committed > /mnt/ws/committed.txt
afs ctl checkpoint /mnt/ws --name pre-crash | jq -c "{snapshot: .snapshot.name}"
echo lost > /mnt/ws/uncommitted.txt
echo "overwritten-after-checkpoint" > /mnt/ws/committed.txt
crash /mnt/ws
echo "client killed with SIGKILL (no final checkpoint, lease not released)"
'
t0=$(date +%s.%N)
client G '
for i in $(seq 120); do
  if mnt $FS@main /mnt/ws checkpointed 2>/tmp/err; then break; fi
  grep -q lease /tmp/mount.ws.log && { echo "waiting for the crashed writer lease to expire..."; rm -f /tmp/mount.ws.log; sleep 2; continue; }
  cat /tmp/mount.ws.log; exit 1
done
echo "committed.txt = $(cat /mnt/ws/committed.txt)"
[ "$(cat /mnt/ws/committed.txt)" = committed ] && [ ! -e /mnt/ws/uncommitted.txt ] && echo "recovered to the last checkpoint: ok"
umnt /mnt/ws
'
echo "RESULT crash_takeover_s=$(awk -v s=$t0 -v e=$(date +%s.%N) 'BEGIN{printf "%.1f", e-s}')" | tee -a "$RES.raw"

step "11. Storage before GC"
afs usage "$FS"; afs usage "$FS" --json > "$RES.usage_before"

step "12. Delete branches and garbage-collect"
afs branch delete "$FS" exp-b
afs snapshot delete "$FS" exp-b-built
afs gc --dry-run --keep-checkpoints 0 | jq -c '{garbage_candidates, garbage_bytes, skipped_young, live_objects}' || true
GRACE=${AGENTFS_GC_GRACE:-90s}
echo "waiting out the GC grace window ($GRACE) so exp-b's unique objects become collectable..."
sleep $(( ${GRACE%s} + 5 ))
afs gc --keep-checkpoints 0 > "$RES.gc"; jq -c "{pruned_checkpoints, garbage_candidates, swept, swept_bytes, skipped_young, live_objects, live_packs}" "$RES.gc"
afs usage "$FS"; afs usage "$FS" --json > "$RES.usage_after"
client H '
mnt $FS@main /mnt/ws immutable
cd /mnt/ws/repo && git fsck --no-dangling 2>&1 | tail -2 && echo "git fsck on main after GC: ok"
sha256sum fzf | cut -c1-16
umnt /mnt/ws
'

step "Summary"
result
echo "usage_before: $(jq -c . "$RES.usage_before")"
echo "usage_after:  $(jq -c . "$RES.usage_after")"
echo "note: gc is tenant-wide; the swept totals include garbage from other filesystems in the dev tenant"
echo "gc:           $(jq -c '{swept, swept_bytes, live_objects, live_packs}' "$RES.gc" 2>/dev/null || cat "$RES.gc")"
echo "log: $LOG"
