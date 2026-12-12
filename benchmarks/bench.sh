#!/usr/bin/env bash
# Runs a benchmark script in the bench container under fresh tenants.
# Dedup is per tenant, so sharing one would let a run (or a later target in
# the same run) reuse objects another uploaded (same repos, same fio data)
# and look cheaper than a first upload. run.sh therefore runs once per
# target, each with its own tenant. Tenants are created by afs-server,
# which holds the DB credentials.
#   benchmarks/bench.sh run.sh TARGETS="agentfs nbd" [ENV=VALUE...]
#   benchmarks/bench.sh versioning.sh [ENV=VALUE...]
#   benchmarks/bench.sh afs-bench [ENV=VALUE...] [-- afs-bench args]
set -euo pipefail
cd "$(dirname "$0")/.."
script=${1:?usage: bench.sh run.sh|versioning.sh|afs-bench [ENV=VALUE...]}; shift
envs=(); targets="ext4 zfs agentfs overlay nbd juicefs"
while [ $# -gt 0 ] && [ "$1" != -- ]; do
  case $1 in TARGETS=*) targets=${1#TARGETS=} ;; *) envs+=(-e "$1") ;; esac; shift
done
[ "${1:-}" = -- ] && shift

tenant() {  # prints -e flags for a fresh tenant
  local t=bench-$(date +%Y%m%d-%H%M%S)-$1 tok; tok=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  docker compose -f deploy/docker-compose.yml exec -T afs-server afs-server tenant-create "$t" "$tok" >&2
  echo "-e AFS_TOKEN=$tok -e BENCH_TENANT=$t"
}
run() { docker compose -f deploy/docker-compose.yml --profile bench run --rm -T "$@"; }

case $script in
  run.sh)
    for t in $targets; do
      # shellcheck disable=SC2046
      run $(tenant "$t") ${envs[@]+"${envs[@]}"} -e TARGETS="$t" bench bash /src/benchmarks/run.sh \
        || { echo "bench.sh: target $t FAILED" >&2; rc=1; }
    done; exit ${rc:-0} ;;
  afs-bench)
    run $(tenant afsbench) ${envs[@]+"${envs[@]}"} bench afs-bench -out "/src/benchmarks/results/raw/afs-bench-$(date +%Y%m%d-%H%M%S).jsonl" "$@" ;;
  *)
    run $(tenant "${script%.sh}") ${envs[@]+"${envs[@]}"} bench bash "/src/benchmarks/$script" ;;
esac
