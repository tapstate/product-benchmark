#!/bin/sh
# Bring up the Tapstate 0.9.0 server on the shared stack exactly as the Show HN demo does, then apply and
# start player_360. Assumes the base stack is up and seeded.
set -eu
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=bench
DC="docker compose -f base.yml -f ts.yml"
ADMIN_USER=demo; ADMIN_PASSWORD='Live-join-demo-1'; URL=http://127.0.0.1:8080
cli() { TAPSTATE_PASSWORD="$ADMIN_PASSWORD" ./tapstate-cli/tapstate -w ts/work -c "$URL" -u "$ADMIN_USER" "$@"; }
repl() { printf '%s\n' "$@" exit | cli 2>&1; }
entry() { $DC exec -T server curl -fsS --max-time 5 http://127.0.0.1:8080/auth/storage-entry 2>/dev/null | jq -r '.entry // empty' 2>/dev/null || true; }
await_entry() { i=0; until [ "$(entry)" = "$1" ]; do i=$((i+1)); [ $i -lt 150 ] || { echo "no $1"; exit 1; }; sleep 2; done; }
setup_post() { $DC exec -T server curl -fsS --max-time 90 -H 'Content-Type: application/json' --data-binary @- "$MGMT$1"; }
$DC run --rm --no-deps -T --entrypoint sh server -ec '
  dir=$TAPSTATE_INSTALLATION_DIRECTORY
  [ -d "$dir" ] || java -jar /opt/tapstate/tapstate.jar installation --initialize "--tapstate.installation.directory=$dir"' >/dev/null
$DC up -d --wait server >/dev/null 2>&1 || $DC up -d server
i=0; until [ -n "$(entry)" ]; do i=$((i+1)); [ $i -lt 150 ] || exit 1; sleep 2; done
MGMT="$($DC exec -T server sh -ec 'cat "$TAPSTATE_INSTALLATION_DIRECTORY/stage.json"' | jq -r .managementUrl)"
if [ "$(entry)" = SETUP_REQUIRED ]; then
  setup="$(printf '{}' | setup_post /api/storage/status | jq -ce '
      def mongo($db): {kind: "MONGODB", database: $db, uri: ("mongodb://mongo:27017/" + $db + "?directConnection=true")};
      {operationId, generation: .setupGeneration, candidate: {
          configuration: mongo("tapstate_config"), cache: mongo("tapstate_cache"), master: mongo("views")}}')"
  stamp="$(printf '%s' "$setup" | jq -c '. + {layer: "CACHE"}' | setup_post /api/storage/test | jq -er .testStamp)"
  printf '%s' "$setup" | jq -c --arg s "$stamp" '. + {testStamps: {CACHE: $s}}' | setup_post /api/storage/setup/commit >/dev/null
  await_entry FIRST_ADMIN_REQUIRED
fi
if [ "$(entry)" = FIRST_ADMIN_REQUIRED ]; then
  jq -n --arg u "$ADMIN_USER" --arg p "$ADMIN_PASSWORD" '{username: $u, password: $p}' | setup_post /installation/first-admin >/dev/null
fi
await_entry LOGIN
$DC up -d browser-gateway >/dev/null 2>&1; sleep 3
repl "apply source/crm.tap.yml" "apply source/wagers.tap.yml" "discover-schema crm" "discover-schema wagers" "apply" "start player_360"
