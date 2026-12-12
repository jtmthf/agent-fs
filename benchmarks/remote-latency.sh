#!/usr/bin/env bash
# Simulated remote object storage: delays every packet afs-server sends to
# the S3 container by DELAY (tc netem with a destination filter in
# afs-server's network namespace), so each S3 request pays about DELAY of
# extra round-trip time. SeaweedFS's own internal traffic is untouched.
# Then runs run.sh on the agentfs targets. Results are labelled
# "simulated-s3-rtt=<DELAY>"; they model latency only, not cloud S3.
# JuiceFS is not included: it talks to S3 from the bench container, whose
# image has no tc.
#   benchmarks/remote-latency.sh [DELAY] [TARGETS]
set -euo pipefail
cd "$(dirname "$0")/.."
DELAY=${1:-20ms}
TARGETS=${2:-"agentfs overlay nbd"}
SRV=$(docker compose -f deploy/docker-compose.yml ps -q afs-server)
S3IP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(docker compose -f deploy/docker-compose.yml ps -q s3)")
ns() { docker run --rm --net container:$SRV --cap-add NET_ADMIN nicolaka/netshoot "$@"; }
ns sh -c "tc qdisc replace dev eth0 root handle 1: prio &&
  tc qdisc add dev eth0 parent 1:3 handle 30: netem delay $DELAY &&
  tc filter add dev eth0 protocol ip parent 1:0 prio 3 u32 match ip dst $S3IP/32 flowid 1:3"
trap 'ns tc qdisc del dev eth0 root || true' EXIT
echo "afs-server -> s3 ($S3IP): $(ns sh -c "ping -c 3 -q $S3IP | tail -1")"
benchmarks/bench.sh run.sh TARGETS="$TARGETS" LABEL="simulated-s3-rtt=$DELAY"
