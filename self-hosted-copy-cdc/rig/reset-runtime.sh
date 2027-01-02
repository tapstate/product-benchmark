#!/bin/sh
# reset-runtime.sh [install]: run ON the runtime node. Removes the Tapstate server container copybench-ts, its
# data volume and the administrator credentials, then drops the OS page cache. With "install", installs a fresh
# server with tapstate/install.sh (storage on STORE_URI) and checks that it has no pipelines and that the cluster has
# exactly one member (GET /api/cluster/members): the rig installs one server, and whether a ring has backups, and so
# whether it reads ahead, depends on how many members there are, so any other count fails the reset before a run.
#   STORE_URI='mongodb://<ip>:27017/?replicaSet=rs-store' sh rig/reset-runtime.sh install
# Reset the store node first (rig/reset-db-node.sh store): a fresh installation needs empty storage databases.
# The last line is JSON: {"role","tapstateRemoved","installed","pipelines","members","ok"}; exits 1 unless ok.
# The server image is TAPSTATE_IMAGE of rig/pins.env. Environment:
#   STORE_URI       State Store URI (needed with install)
#   TAPSTATE_CREDS  credentials file (default ~/copybench/creds.json)
#   CONNECTORS      directory holding mongodb-connector.jar (default ~/copybench/artifacts)
set -eu
MODE=${1:-}
case $MODE in ''|install) ;; *) echo "usage: reset-runtime.sh [install]" >&2; exit 2 ;; esac
HERE=$(cd "$(dirname "$0")" && pwd)
N=copybench-ts
PORT=8080
CREDS=${TAPSTATE_CREDS:-$HOME/copybench/creds.json}
. "$HERE/pins.env"
export CONNECTORS=${CONNECTORS:-$HOME/copybench/artifacts}

if docker container inspect "$N" > /dev/null 2>&1; then
  docker stop -t 60 "$N" > /dev/null
  docker rm -v "$N" > /dev/null
fi
if docker volume inspect "$N-data" > /dev/null 2>&1; then docker volume rm "$N-data" > /dev/null; fi
rm -f "$CREDS"
REMOVED=true
docker container inspect "$N" > /dev/null 2>&1 && REMOVED=false
docker volume inspect "$N-data" > /dev/null 2>&1 && REMOVED=false
sync
echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null

PIPELINES=null MEMBERS=null
if [ "$MODE" = install ]; then
  : "${STORE_URI:?set STORE_URI for install}"
  mkdir -p "$(dirname "$CREDS")"
  NET=host sh "$HERE/../tapstate/install.sh" "$N" "$TAPSTATE_IMAGE" "$PORT" "$STORE_URI" "$CREDS"
  PIPELINES=$(python3 - "$PORT" "$CREDS" <<'EOF'
import json, sys, urllib.request
u = "http://127.0.0.1:%s" % sys.argv[1]
c = json.load(open(sys.argv[2]))
req = urllib.request.Request(u + "/auth/login", json.dumps(c).encode(), {"Content-Type": "application/json"})
t = json.loads(urllib.request.urlopen(req, timeout=30).read())["token"]
get = lambda path: json.loads(urllib.request.urlopen(urllib.request.Request(u + path,
        headers={"Authorization": "Bearer " + t}), timeout=30).read())
print(json.dumps([x["id"] for x in get("/api/pipelines")["items"]]), len(get("/api/cluster/members")["members"]))
EOF
)
  MEMBERS=${PIPELINES##* } PIPELINES=${PIPELINES% *}
fi

OK=$REMOVED
[ "$MODE" != install ] || { [ "$PIPELINES" = "[]" ] && [ "$MEMBERS" = 1 ]; } || OK=false
echo "{\"role\": \"runtime\", \"tapstateRemoved\": $REMOVED, \"installed\": $([ "$MODE" = install ] && echo true || echo false), \"pipelines\": $PIPELINES, \"members\": $MEMBERS, \"ok\": $OK}"
[ "$OK" = true ]
