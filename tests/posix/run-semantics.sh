#!/usr/bin/env bash
# Runs semantics.py on checkpointed and durable mounts, then checks
# cross-client durability: after fsync in durable mode another client sees
# the data immediately; in checkpointed mode it does not until a checkpoint.
#   docker compose -f deploy/docker-compose.yml run --rm agent bash /src/tests/posix/run-semantics.sh
set -uo pipefail
source /src/tests/lib.sh
OUT=/src/tests/posix/results/semantics.txt
{
echo "# targeted POSIX semantics on agentfs, kernel $(uname -r), $(date -u +%FT%TZ)"
for mode in checkpointed durable; do
  FS=sem-$mode-$(date +%s); afs create $FS >/dev/null
  mnt $FS /mnt/s $mode
  echo "## $mode mode"
  python3 /src/tests/posix/semantics.py /mnt/s
  echo "## cross-client visibility after fsync ($mode)"
  python3 -c "import os; fd=os.open('/mnt/s/visible',os.O_CREAT|os.O_WRONLY,0o644); os.write(fd,b'synced'); os.fsync(fd); os.close(fd)"
  got=$(afs cat $FS@main:/visible 2>/dev/null || echo "<not visible>")
  echo "another client reads: $got"
  if [ $mode = durable ]; then [ "$got" = synced ] && echo "PASS durable fsync is visible to other clients" || echo "FAIL durable fsync not visible"
  else [ "$got" != synced ] && echo "PASS checkpointed fsync is local-only until checkpoint (as documented)" || echo "NOTE checkpointed data visible early"
    afs ctl checkpoint /mnt/s >/dev/null; got=$(afs cat $FS@main:/visible); [ "$got" = synced ] && echo "PASS visible after checkpoint"; fi
  umnt /mnt/s
done
} 2>&1 | tee "$OUT"
