#!/bin/sh
# build-full.sh COMMIT...: on the Bench Host. Builds the full server image copybench/tapstate:<first 8 hex of COMMIT>
# of each COMMIT on the runtime node with ../../tapstate/build-image.sh (Maven package of the app and its modules,
# then the Dockerfile's server target; the image's org.opencontainers.image.revision label is COMMIT), from a clone of
# FORK (default https://github.com/DaladaLee/tapstate) on the runtime node, and records COMMIT in ~/s4/revs/<tag> so
# run.sh runs that image with TAPSTATE_REVISION=COMMIT. Use it when the class patching of ../patch-image-*.sh does
# not apply, i.e. for any revision other than the one of the base image tarball. The bench runtime node has Docker
# without the buildx plugin, which the Dockerfile needs; the first build installs BUILDX (a pinned release binary).
#   sh build-full.sh <commit> [<commit> ...]
set -e
D=$(cd "$(dirname "$0")" && pwd)
. "$D/lib.sh"
FORK=${FORK:-https://github.com/DaladaLee/tapstate}
BUILDX=https://github.com/docker/buildx/releases/download/v0.19.3/buildx-v0.19.3.linux-amd64
mkdir -p ~/s4/revs
for C in "$@"; do
  TAG=$(printf '%s' "$C" | cut -c1-8)
  { echo "docker buildx version > /dev/null 2>&1 || { mkdir -p ~/.docker/cli-plugins; curl -fsSL --max-time 120 -o ~/.docker/cli-plugins/docker-buildx $BUILDX; chmod +x ~/.docker/cli-plugins/docker-buildx; }"
    echo "mkdir -p ~/bi/rig ~/bi/tapstate"
    echo "cat > ~/bi/rig/pins.env <<'SHEOF'"; cat "$D/../../rig/pins.env"; echo SHEOF
    echo "cat > ~/bi/tapstate/build-image.sh <<'SHEOF'"; cat "$D/../../tapstate/build-image.sh"; echo SHEOF
    echo "[ -d ~/copybench/tapstate-src/.git ] || git clone -q $FORK ~/copybench/tapstate-src"
    echo "git -C ~/copybench/tapstate-src fetch -q origin"
    echo "SRC=~/copybench/tapstate-src sh ~/bi/tapstate/build-image.sh $C"; } | on runtime
  # on() reports no remote exit status, so check the result itself.
  R=$(echo "docker image inspect -f '{{index .Config.Labels \"org.opencontainers.image.revision\"}}' copybench/tapstate:$TAG" | on runtime)
  [ "$R" = "$C" ] || { log "FAIL full build of $C (revision label '$R')"; exit 1; }
  echo "$C" > ~/s4/revs/"$TAG"
  log "built copybench/tapstate:$TAG from $C (full build)"
done
