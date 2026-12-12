#!/usr/bin/env bash
# Reclaims storage used by benchmark tenants: deletes every filesystem in
# the bench-* tenants (and bench-* filesystems in the dev tenant), runs GC
# per tenant, then vacuums SeaweedFS. Benchmark runs write 1-2 GB each and
# the local VM disk is small; a full disk stops SeaweedFS accepting writes.
#   benchmarks/cleanup.sh [GRACE]     (GRACE must exceed the server's max commit age, default 25m)
set -euo pipefail
cd "$(dirname "$0")/.."
GRACE=${1:-25m}
C="docker compose -f deploy/docker-compose.yml"
tokens=deploy/.cleanup-tokens.tmp
trap 'rm -f $tokens' EXIT
: > $tokens
for t in $($C exec -T postgres psql -U agentfs -d agentfs -Atc "select id from tenants where id like 'bench-%'"); do
  tok=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  $C exec -T afs-server afs-server tenant-create "$t" "$tok" >/dev/null && echo "$t $tok" >> $tokens
done
echo "dev ${AFS_DEV_TOKEN:-dev-admin-token}" >> $tokens
$C run --rm -T agent bash -c '
n=0
while read t tok; do
  export AFS_TOKEN=$tok
  for fs in $(afs --json list | jq -r ".filesystems[]?.name"); do
    case "$t:$fs" in dev:bench-*|bench-*:*) afs delete "$fs" >/dev/null && n=$((n+1));; esac
  done
  afs --json gc --grace '"$GRACE"' | jq -c "select(.swept > 0) | {tenant: \"$t\", swept, swept_bytes}"
done < /src/'"$tokens"'
echo "deleted $n filesystems"'
docker exec "$($C ps -q s3)" sh -c 'printf "lock\nvolume.vacuum -garbageThreshold 0.001\nunlock\n" | weed shell' >/dev/null 2>&1
echo "vacuumed SeaweedFS"
