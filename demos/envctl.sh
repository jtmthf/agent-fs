#!/usr/bin/env bash
# envctl: a deliberately small execution-environment abstraction over Docker.
# An environment is a container that holds only an agentfs API token; it
# attaches filesystems through the same public interface (afs mount) a
# production sandbox platform would use.
#   envctl create NAME                     start an environment
#   envctl attach NAME FS[@REF] PATH [MODE] mount a filesystem (checkpointed|durable|immutable)
#   envctl detach NAME PATH                unmount (final checkpoint)
#   envctl exec NAME CMD...                run a command inside
#   envctl destroy NAME                    remove the environment (its filesystems persist)
set -euo pipefail
NET=${AGENTFS_NETWORK:-agentfs_default}
IMAGE=${AGENTFS_IMAGE:-agentfs:dev}
TOKEN=${AFS_TOKEN:-dev-admin-token}
cmd=${1:?usage: envctl create|attach|detach|exec|destroy ...}; shift
case $cmd in
create)
  docker run -d --rm --name "env-$1" --network "$NET" --device /dev/fuse --cap-add SYS_ADMIN \
    --security-opt apparmor:unconfined -e AFS_SERVER=http://afs-server:7070 -e AFS_TOKEN="$TOKEN" \
    -e AFS_CACHE_DIR=/cache --tmpfs /cache:size=4g "$IMAGE" sleep infinity >/dev/null
  echo "environment $1 created" ;;
attach)
  name=$1 target=$2 path=$3 mode=${4:-checkpointed} rf="/tmp/ready.$(echo "$3" | tr / _)"
  docker exec "env-$name" mkdir -p "$path"
  docker exec -d "env-$name" sh -c "afs mount '$target' '$path' --mode $mode --ready-file $rf --allow-other 2>>/tmp/mount.log"
  for i in $(seq 200); do docker exec "env-$name" test -f "$rf" && { echo "$name: attached $target at $path ($mode)"; exit 0; }; sleep 0.05; done
  docker exec "env-$name" cat /tmp/mount.log; exit 1 ;;
detach)
  name=$1 rf="/tmp/ready.$(echo "$2" | tr / _)"
  docker exec "env-$name" sh -c "pid=\$(cat $rf); kill -TERM \$pid; while kill -0 \$pid 2>/dev/null; do sleep 0.05; done; rm -f $rf"
  echo "$name: detached $2" ;;
exec) name=$1; shift; docker exec "env-$name" "$@" ;;
destroy) docker rm -f "env-$1" >/dev/null; echo "environment $1 destroyed" ;;
*) echo "unknown command $cmd"; exit 2 ;;
esac
