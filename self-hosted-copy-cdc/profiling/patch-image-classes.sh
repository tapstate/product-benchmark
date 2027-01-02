#!/bin/sh
# Usage: SRC_DIR=<tapstate sources at COMMIT> sh profiling/patch-image-classes.sh BASE_IMAGE NEW_TAG COMMIT SOURCE...
# On a host with Docker and BASE_IMAGE (the runtime host). Builds NEW_TAG: BASE_IMAGE with the classes of each
# SOURCE (a .java path relative to SRC_DIR, e.g.
# runtime/srs/src/main/java/io/tapstate/runtime/srs/NativeSrsCaptureRunUnit.java) recompiled from SRC_DIR and put
# into the jar of its module (the directory before /src/main/java: srs -> BOOT-INF/lib/srs-<version>.jar), or into
# BOOT-INF/classes for the app module. Nothing
# else in the image changes. The sources are compiled together with javac 21 (eclipse-temurin:21-jdk) against the
# image's own classes and jars; a source whose compiled class set differs from the one in the jar stops the build.
# SRC_DIR must hold COMMIT's sources, e.g. `git -C <tapstate checkout> archive COMMIT SOURCE... | tar x -C SRC_DIR`.
# NEW_TAG gets the label io.tapstate.benchmark.patched-commit=COMMIT and keeps the base revision label.
# Example (diag 5 of the Copy profile):
#   SRC_DIR=~/diag5-src sh profiling/patch-image-classes.sh copybench/tapstate:1b8c0e08 copybench/tapstate:1b8c0e08-diag5 \
#     44bd4c38b6a62682e37e46284a16df50a1205550 runtime/srs/src/main/java/io/tapstate/runtime/srs/NativeSrsCaptureRunUnit.java \
#     adapters/adapter-pdk/src/main/java/io/tapstate/adapters/pdk/PdkCapturePort.java \
#     adapters/adapter-mongo-store/src/main/java/io/tapstate/adapters/mongostore/MongoSrsLogStore.java
# Prints the new image's id, base revision label and patched-commit label.
set -eu
USAGE="usage: SRC_DIR=<dir> patch-image-classes.sh BASE_IMAGE NEW_TAG COMMIT SOURCE..."
BASE=${1:?$USAGE}
TAG=${2:?$USAGE}
COMMIT=${3:?$USAGE}
shift 3
[ $# -gt 0 ] || { echo "$USAGE" >&2; exit 2; }
SRC_DIR=${SRC_DIR:?$USAGE}
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT

mkdir -p "$W/src" "$W/out" "$W/BOOT-INF/lib"
for s in "$@"; do
  mkdir -p "$W/src/$(dirname "$s")" && cp "$SRC_DIR/$s" "$W/src/$s"
done
C=$(docker create "$BASE"); docker cp "$C:/opt/tapstate/tapstate.jar" "$W/tapstate.jar"; docker rm -v "$C" > /dev/null
(cd "$W" && unzip -q tapstate.jar 'BOOT-INF/lib/*' 'BOOT-INF/classes/*' -d x)
J="docker run --rm -u $(id -u):$(id -g) -v $W:/w -w /w eclipse-temurin:21-jdk"
$J javac --release 21 -proc:none -nowarn -d out -cp "x/BOOT-INF/classes:x/BOOT-INF/lib/*" $(printf 'src/%s ' "$@")

JARS=""
CLASSES=""
for s in "$@"; do
  module=$(basename "${s%%/src/main/java/*}")
  class=${s#*/src/main/java/}; class=${class%.java}
  if [ "$module" = app ]; then
    # The application's own classes sit in BOOT-INF/classes, not in a module jar.
    (cd "$W/x/BOOT-INF/classes" && find . -path "./$class.class" -o -path "./$class\$*.class") | sed 's#^\./##' | sort > "$W/old.txt"
    (cd "$W/out" && find . -path "./$class.class" -o -path "./$class\$*.class") | sed 's#^\./##' | sort > "$W/new.txt"
    diff "$W/old.txt" "$W/new.txt" > /dev/null || { echo "patch-image-classes: class set of $class differs from BOOT-INF/classes" >&2; exit 1; }
    while read -r f; do mkdir -p "$W/BOOT-INF/classes/$(dirname "$f")"; cp "$W/out/$f" "$W/BOOT-INF/classes/$f"; CLASSES="$CLASSES BOOT-INF/classes/$f"; done < "$W/new.txt"
    continue
  fi
  jar=$(cd "$W/x/BOOT-INF/lib" && ls "$module"-[0-9]*.jar)
  [ "$(echo "$jar" | wc -l)" -eq 1 ] || { echo "patch-image-classes: want one $module-<version>.jar, found: $jar" >&2; exit 1; }
  unzip -Z1 "$W/x/BOOT-INF/lib/$jar" | grep -E "^$class(\\\$[^/]*)?\\.class\$" | sort > "$W/old.txt"
  (cd "$W/out" && find . -path "./$class.class" -o -path "./$class\$*.class") | sed 's#^\./##' | sort > "$W/new.txt"
  diff "$W/old.txt" "$W/new.txt" > /dev/null || { echo "patch-image-classes: class set of $class differs from $jar" >&2; exit 1; }
  [ -f "$W/BOOT-INF/lib/$jar" ] || { cp "$W/x/BOOT-INF/lib/$jar" "$W/BOOT-INF/lib/"; JARS="$JARS BOOT-INF/lib/$jar"; }
  cp "$W/new.txt" "$W/classes-$jar.txt"
  $J sh -c "cd out && jar uf ../BOOT-INF/lib/$jar \$(cat ../classes-$jar.txt)"
done
# Spring Boot reads nested jars only when they are stored uncompressed (-0).
cp "$W/tapstate.jar" "$W/tapstate-patched.jar"
$J jar -u0f tapstate-patched.jar $JARS $CLASSES

C=$(docker create "$BASE"); docker cp "$W/tapstate-patched.jar" "$C:/opt/tapstate/tapstate.jar"
docker commit --change "LABEL io.tapstate.benchmark.patched-commit=$COMMIT" "$C" "$TAG" > /dev/null; docker rm -v "$C" > /dev/null
docker image inspect -f '{{.Id}} {{index .Config.Labels "org.opencontainers.image.revision"}} {{index .Config.Labels "io.tapstate.benchmark.patched-commit"}}' "$TAG"
