#!/bin/sh
# mongod-alloc.sh: store node. The store's memory allocator setup: transparent huge pages, GLIBC_TUNABLES of the mongod
# container, its startup log lines on rseq, tcmalloc and huge pages, and serverStatus tcmalloc's per-CPU cache flag.
#   sh mongod-alloc.sh
set -e
cat /sys/kernel/mm/transparent_hugepage/enabled /sys/kernel/mm/transparent_hugepage/defrag
sudo docker exec mongod sh -c 'echo GLIBC_TUNABLES=$GLIBC_TUNABLES'
sudo docker logs mongod 2>&1 | grep -iE 'rseq|tcmalloc|hugepage' | cut -c1-500 | head -5 || true
sudo docker exec mongod mongosh --quiet --eval 'const t=db.serverStatus({tcmalloc: 2}).tcmalloc; print(db.version(), JSON.stringify({usingPerCPUCaches: t.usingPerCPUCaches, keys: Object.keys(t), tc: Object.keys(t.tcmalloc||{}).slice(0,40)}))'
