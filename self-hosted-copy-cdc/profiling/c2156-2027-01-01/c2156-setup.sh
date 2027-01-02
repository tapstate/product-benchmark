#!/bin/sh
# c2156-setup.sh HARNESS_COMMIT: on the Bench Host, once the lease in ~/s4/env is ready. Puts the harness commit
# (DaladaLee/product-benchmark, branch gc-log-2026-12-31) into ~/s4/shc the way earlier campaigns did (git archive of
# self-hosted-copy-cdc; the previous ~/s4/shc is kept as ~/s4/shc.old-<time>), records it in ~/s4/shc/COMMIT and
# builds ~/s4/shc/harness/target/copybench.jar on the runtime node (as 2026-12-28-final/build-jar.sh). Every run of the
# campaign must use this one commit; c2156-round.sh refuses another.
#   sh ~/s4/c2156/c2156-setup.sh <full harness commit>
set -e
H=${1:?usage: c2156-setup.sh HARNESS_COMMIT}
REPO=https://github.com/DaladaLee/product-benchmark
[ -d ~/s4/pb-src/.git ] || git clone -q "$REPO" ~/s4/pb-src
git -C ~/s4/pb-src fetch -q origin
[ "$(git -C ~/s4/pb-src rev-parse "$H^{commit}")" = "$H" ] || { echo "give the full commit" >&2; exit 1; }
git -C ~/s4/pb-src merge-base --is-ancestor "$H" origin/gc-log-2026-12-31 || { echo "$H is not on gc-log-2026-12-31" >&2; exit 1; }
rm -rf ~/s4/shc.new; mkdir -p ~/s4/shc.new
git -C ~/s4/pb-src archive "$H" self-hosted-copy-cdc | tar -x --strip-components=1 -C ~/s4/shc.new
echo "$H" > ~/s4/shc.new/COMMIT
[ ! -d ~/s4/shc ] || mv ~/s4/shc ~/s4/shc.old-$(date +%m%d%H%M%S)
mv ~/s4/shc.new ~/s4/shc
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
# The runtime host's shell expands the ids (outside the container's quotes): the build output is then the runtime
# user's, so the next setup's rm -rf can remove it.
{ echo "rm -rf ~/hb-src; mkdir -p ~/hb-src; base64 -d <<'TAREOF' | tar xz -C ~/hb-src"; (cd ~/s4/shc/harness && tar cz pom.xml src) | base64; echo TAREOF
  echo "cd ~/hb-src && docker run --rm -v \$PWD:/src -v copybench-m2:/root/.m2 -w /src maven:3.9-eclipse-temurin-21 sh -c 'mvn -q -B package; rc=\$?; chown -R '\$(id -u):\$(id -g)' /src; exit \$rc' > ~/hb-build.log 2>&1 || { tail -n 20 ~/hb-build.log; exit 1; }"
  echo "base64 ~/hb-src/target/copybench.jar"; } | on runtime | base64 -d > ~/s4/copybench.jar.new
[ -s ~/s4/copybench.jar.new ] || { echo "no jar came back from the runtime build" >&2; exit 1; }
mkdir -p ~/s4/shc/harness/target && mv ~/s4/copybench.jar.new ~/s4/shc/harness/target/copybench.jar
log "c2156 harness $H in ~/s4/shc, jar $(sha256sum ~/s4/shc/harness/target/copybench.jar | cut -c1-16)"
echo "harness $H jar $(sha256sum ~/s4/shc/harness/target/copybench.jar | cut -d' ' -f1)"
