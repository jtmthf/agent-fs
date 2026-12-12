#!/usr/bin/env bash
# Spec §14: filesystems are independent of compute. Run from the repo root
# with the compose stack up (deploy/: docker compose --profile server up -d).
set -euo pipefail
cd "$(dirname "$0")/.."
E=demos/envctl.sh
afs() { docker compose -f deploy/docker-compose.yml run --rm -T agent afs "$@" 2>&1 | grep -v "Container agentfs-agent-run"; }
step() { printf '\n=== %s\n' "$*"; }
LOG=demos/results/exec-env-$(date +%Y%m%d-%H%M%S).log
exec > >(tee "$LOG") 2>&1
S=$(date +%s); WS=ws-$S; DATA=data-$S
trap '$E destroy a >/dev/null 2>&1; $E destroy b >/dev/null 2>&1; $E destroy c >/dev/null 2>&1; true' EXIT

afs create $WS >/dev/null; afs create $DATA >/dev/null
echo "seed" | afs write $DATA:/dataset/readme.txt - >/dev/null
$E create a; $E create b; $E create c

step "1. One environment mounting multiple filesystems"
$E attach a $WS /mnt/ws
$E attach a $DATA /mnt/data immutable
$E exec a sh -c 'cat /mnt/data/dataset/readme.txt > /mnt/ws/copied.txt && echo "a: copied from data fs into workspace: $(cat /mnt/ws/copied.txt)"'
$E exec a afs ctl checkpoint /mnt/ws --name s1 | jq -c '{snapshot: .snapshot.name}'

step "2. Multiple environments mounting the same immutable snapshot"
$E attach b $WS@s1 /mnt/s1 immutable
$E attach c $WS@s1 /mnt/s1 immutable
echo "b reads: $($E exec b cat /mnt/s1/copied.txt)   c reads: $($E exec c cat /mnt/s1/copied.txt)"
$E exec b sh -c 'touch /mnt/s1/x 2>&1 || true'
$E detach b /mnt/s1; $E detach c /mnt/s1

step "3. Multiple environments sharing a mutable filesystem"
echo "FUSE: a second writable mount of the same branch is refused (single writer per branch):"
$E attach b $WS /mnt/ws 2>&1 | tail -1 || true
echo "Shared mutable access goes through the file API gateway instead (serialized, committed per call):"
$E detach a /mnt/ws
for env in b c; do $E exec $env sh -c "echo from-$env | afs write $WS:/shared/$env.txt - | cut -c1-60"; done
$E exec a afs ls $WS:/shared

step "4. Destroying an environment does not destroy its filesystems"
$E attach a $WS /mnt/ws
$E exec a sh -c 'echo "work before destroy" > /mnt/ws/work.txt'
$E detach a /mnt/ws
$E destroy a
afs ls $WS

step "5. Recreating an environment and reattaching its filesystem"
$E create a
$E attach a $WS /mnt/ws
echo "a (recreated) reads: $($E exec a cat /mnt/ws/work.txt)"

step "6. Moving a filesystem between independently running clients"
$E exec a sh -c 'echo "written on a" > /mnt/ws/moved.txt'
$E detach a /mnt/ws
$E attach b $WS /mnt/ws
echo "b reads after the move: $($E exec b cat /mnt/ws/moved.txt)"
$E detach b /mnt/ws

step "7. Reading and modifying through the API with no execution environment"
afs cat $WS:/moved.txt
echo "edited via API" | afs write $WS:/api-edit.txt - | cut -c1-70
afs grep $WS 'written on'

step "8. Forking and attaching independent writable branches to different environments"
afs snapshot create $WS base >/dev/null
afs branch create $WS fork-b --from base; afs branch create $WS fork-c --from base
$E attach b $WS@fork-b /mnt/ws; $E attach c $WS@fork-c /mnt/ws
$E exec b sh -c 'echo b-version > /mnt/ws/moved.txt'; $E exec c sh -c 'echo c-version > /mnt/ws/moved.txt'
$E detach b /mnt/ws; $E detach c /mnt/ws
afs diff $WS@fork-b fork-c
echo "base: $(afs cat $WS@base:/moved.txt)  fork-b: $(afs cat $WS@fork-b:/moved.txt)  fork-c: $(afs cat $WS@fork-c:/moved.txt)"
afs inspect $WS
echo; echo "log: $LOG"
