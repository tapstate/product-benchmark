#!/bin/sh
# install.sh NAME IMAGE PORT STORE_URI CREDS
# Installs one Tapstate server the on-prem way of the pinned revision and leaves it running:
# initialize an owner-only installation directory, start the server, test and commit three-layer
# MongoDB storage (configuration, durable cache, views) on the loopback management channel, authorize
# the installation, create the first administrator (random password, written to CREDS with mode 600)
# and check a normal login. Nothing secret is printed.
#   NAME       container name; its data volume is NAME-data
#   IMAGE      server image from build-image.sh, e.g. copybench/tapstate:1b8c0e08
#   PORT       service port, served on the host
#   STORE_URI  the State Store MongoDB, e.g. mongodb://<ip>:27017/?replicaSet=rs-store, as the
#              server resolves it; databases tapstate_config$SUFFIX, tapstate_cache$SUFFIX and
#              tapstate_views$SUFFIX are created there
#   CREDS      output file for the first administrator's credentials
# Environment:
#   NET          Docker network (default host; with another network PORT is published on 127.0.0.1)
#   SUFFIX       database name suffix (default empty)
#   JAVA_OPTS    JAVA_TOOL_OPTIONS for the server (default -XX:MaxRAMPercentage=65.0); GC_LOG is always appended
#   DOCKER_OPTS  extra `docker run` options, e.g. "--cpuset-cpus=0-7 --memory=24g"
#   CONNECTORS   directory holding mongodb-connector.jar (default ./connectors next to this script);
#                fetched from the public connectors-preview release when missing
# Example: install.sh copybench-ts copybench/tapstate:1b8c0e08 8080 \
#            'mongodb://<ip>:27017/?replicaSet=rs-store' "$HOME/copybench/creds.json"
set -eu
N=$1; IMG=$2; PORT=$3; STORE_URI=$4; CREDS=$5
NET=${NET:-host}
SUFFIX=${SUFFIX:-}
# Every server JVM of the container logs its GC to its own file in the data volume (%t: the JVM's start time), which
# rig/run-copy.sh copies into the run directory. The gc tag alone carries each pause's end and duration;
# filecount=0 keeps one unrotated file per JVM.
GC_LOG='-Xlog:gc:file=/var/lib/tapstate/logs/gc-%t.log:time,uptime:filecount=0'
JAVA_OPTS="${JAVA_OPTS:--XX:MaxRAMPercentage=65.0} $GC_LOG"
DOCKER_OPTS=${DOCKER_OPTS:-}
HERE=$(cd "$(dirname "$0")" && pwd)
CONNECTORS=${CONNECTORS:-$HERE/connectors}
CONNECTOR_URL=https://github.com/tapstate/tapstate/releases/download/connectors-preview/mongodb-connector.jar
. "$HERE/../rig/pins.env"   # CONNECTOR_SHA256
D=/var/lib/tapstate/installation
J="java -jar /opt/tapstate/tapstate.jar"

mkdir -p "$CONNECTORS"
if [ ! -f "$CONNECTORS/mongodb-connector.jar" ]; then
  curl -fsSL --max-time 300 -o "$CONNECTORS/mongodb-connector.jar.part" "$CONNECTOR_URL"
  mv "$CONNECTORS/mongodb-connector.jar.part" "$CONNECTORS/mongodb-connector.jar"
fi
echo "$CONNECTOR_SHA256  $CONNECTORS/mongodb-connector.jar" | sha256sum -c --quiet - \
  || { echo "mongodb-connector.jar does not match the pinned sha256" >&2; exit 1; }

if [ "$NET" = host ]; then
  NETOPTS="--network host"
else
  NETOPTS="--network $NET -p 127.0.0.1:$PORT:$PORT"
fi
docker volume create "$N-data" >/dev/null
docker run --rm -v "$N-data":/var/lib/tapstate -e JAVA_TOOL_OPTIONS= "$IMG" \
  installation --initialize --tapstate.installation.directory=$D >/dev/null
# The verified jar is copied into the volume's seed directory, owned by the image's unprivileged user.
docker run --rm -i -v "$N-data":/var/lib/tapstate --entrypoint sh "$IMG" \
  -ec 'cat > /var/lib/tapstate/connectors/mongodb-connector.jar' < "$CONNECTORS/mongodb-connector.jar"
# shellcheck disable=SC2086
docker run -d --name "$N" $NETOPTS $DOCKER_OPTS --stop-timeout 60 -v "$N-data":/var/lib/tapstate \
  -e JAVA_TOOL_OPTIONS="$JAVA_OPTS" "$IMG" --role=all --tapstate.installation.directory=$D \
  --tapstate.connectors.seed-dir=/var/lib/tapstate/connectors --server.port="$PORT" >/dev/null

# entry: the storage entry the public listener reports (SETUP_REQUIRED, FIRST_ADMIN_REQUIRED, LOGIN...).
entry() {
  docker exec "$N" curl -fsS --max-time 10 "http://127.0.0.1:$PORT/auth/storage-entry" 2>/dev/null \
    | python3 -c 'import json,sys;print(json.load(sys.stdin).get("entry",""))' 2>/dev/null || true
}
await_entry() {
  for _ in $(seq 180); do
    E=$(entry); [ -n "$E" ] && case " $1 " in *" $E "*) echo "storage entry $E"; return 0;; esac
    sleep 2
  done
  echo "server did not reach storage entry $1 (last: ${E:-none}); see docker logs $N" >&2; exit 1
}
# mg PATH: POST stdin to the loopback management listener from inside the container. The listener
# address and the setup capability are read there, so the capability never leaves the container.
mg() {
  docker exec -i "$N" sh -c '
URL=$(sed -n "s/.*\"managementUrl\" *: *\"\([^\"]*\)\".*/\1/p" '$D'/stage.json)
TOK=$(sed -n "s/.*\"token\" *: *\"\([^\"]*\)\".*/\1/p" '$D'/capability.json)
curl -sS --noproxy "*" --max-time 120 -w "\n%{http_code}" -X POST -H "Origin: $URL" \
  -H "X-Tapstate-Setup-Capability: $TOK" -H "Content-Type: application/json" --data-binary @- "$URL$0"' "$1" \
  | python3 -c '
import json,sys
body,_,status=sys.stdin.read().rpartition("\n")
if not status.startswith("2"):
    code=""
    try: code=json.loads(body).get("code","")
    except Exception: pass
    sys.exit("management call %s failed: HTTP %s %s" % (sys.argv[1], status, code))
print(body)' "$1"
}
capability() { docker exec "$N" cat $D/capability.json | python3 -c "import json,sys;d=json.load(sys.stdin);print(d['$1'])"; }

await_entry SETUP_REQUIRED
[ "$(capability purpose)" = SETUP ] || { echo "installation did not issue a SETUP capability" >&2; exit 1; }
REQ=$(OP=$(capability operationId) GEN=$(capability generation) python3 - "$STORE_URI" "$SUFFIX" <<'PY'
import json, os, sys, urllib.parse
uri, suffix = sys.argv[1], sys.argv[2]
parts = urllib.parse.urlsplit(uri)
def layer(name):
    db = name + suffix
    return {"kind": "MONGODB", "uri": urllib.parse.urlunsplit(parts._replace(path="/" + db)), "database": db}
print(json.dumps({"operationId": os.environ["OP"], "generation": int(os.environ["GEN"]),
                  "candidate": {"configuration": layer("tapstate_config"), "cache": layer("tapstate_cache"),
                                "master": layer("tapstate_views")}}))
PY
)
# Storage responses can echo the URI, so only the fields needed are extracted.
# TS0210040 ("CACHE is slow ... test CACHE again") is answered the way its message says: test again.
for i in 1 2 3; do
  if R=$(echo "$REQ" | python3 -c 'import json,sys;d=json.load(sys.stdin);d["layer"]="CACHE";print(json.dumps(d))' \
      | mg /api/storage/test 2>&1); then break; fi
  case "$R" in *TS0210040*) [ "$i" -lt 3 ] && { echo "CACHE test inconclusive (TS0210040), testing again"; sleep 5; continue; };; esac
  echo "$R" >&2; exit 1
done
STAMP=$(echo "$R" | python3 -c 'import json,sys;print(json.load(sys.stdin)["testStamp"])')
R=$(echo "$REQ" | python3 -c 'import json,sys;d=json.load(sys.stdin);d["testStamps"]={"CACHE":sys.argv[1]};print(json.dumps(d))' "$STAMP" \
  | mg /api/storage/setup/commit)
PHASE=$(echo "$R" | python3 -c 'import json,sys;print(json.load(sys.stdin)["setupPhase"])')
echo "storage setup $PHASE"
case "$PHASE" in STORAGE_BOUND|COMPLETE) ;; *) echo "storage setup was not saved" >&2; exit 1;; esac
await_entry "FIRST_ADMIN_REQUIRED RESTART_REQUIRED"
if [ "$E" = RESTART_REQUIRED ]; then
  docker restart -t 60 "$N" >/dev/null
  await_entry FIRST_ADMIN_REQUIRED
fi
docker exec -e JAVA_TOOL_OPTIONS= "$N" $J installation --authorize --tapstate.installation.directory=$D >/dev/null
[ "$(capability purpose)" = FIRST_ADMIN ] || { echo "authorize did not issue a FIRST_ADMIN capability" >&2; exit 1; }
( umask 077; python3 -c 'import json,secrets,sys;json.dump({"username":"copybench-admin","password":secrets.token_urlsafe(24)},open(sys.argv[1],"w"))' "$CREDS" )
chmod 600 "$CREDS"
R=$(mg /installation/first-admin < "$CREDS")
PHASE=$(echo "$R" | python3 -c 'import json,sys;print(json.load(sys.stdin)["phase"])')
[ "$PHASE" = COMPLETE ] || { echo "first administrator was not created" >&2; exit 1; }
await_entry LOGIN
python3 - "$PORT" "$CREDS" <<'PY'
import json, sys, urllib.request
c = json.load(open(sys.argv[2])); u = "http://127.0.0.1:%s" % sys.argv[1]
req = urllib.request.Request(u + "/auth/login", json.dumps(c).encode(), {"Content-Type": "application/json"})
t = json.loads(urllib.request.urlopen(req, timeout=30).read())["token"]
m = json.loads(urllib.request.urlopen(urllib.request.Request(u + "/api/cluster/members",
        headers={"Authorization": "Bearer " + t}), timeout=30).read())
print("login ok, members", [x.get("state") for x in m.get("members", [])])
PY
