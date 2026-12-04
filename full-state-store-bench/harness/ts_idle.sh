#!/bin/bash
# Tapstate only: fresh stack, initial load, then idle cost and state size in MongoDB.
cd "$(dirname "$0")"; export COMPOSE_PROJECT_NAME=bench
. ./sys/ts.sh; R=results/ts/idle; mkdir -p $R
docker compose -f base.yml up -d --wait >/dev/null 2>&1
python3 bench.py seed
start_pipeline > $R/up.log 2>&1
python3 bench.py check --system ts --wait 3600 --stable 300 --out $R/initial-load.json | cut -c1-300
sleep 60
python3 - <<'PY' > $R/idle.json
import json, time, bench
a = bench.mongo_counters(); s1 = bench.docker_stats(); time.sleep(60); s2 = bench.docker_stats(); b = bench.mongo_counters()
c = bench.mongo()
dbs = {d["name"]: d["sizeOnDisk"] for d in c.admin.command("listDatabases")["databases"]}
colls = {}
for db in ("tapstate_cache", "tapstate_config", "views"):
    for n in c[db].list_collection_names():
        st = c[db].command("collStats", n)
        colls[f"{db}.{n}"] = {"count": st.get("count"), "size": st.get("size"), "storage": st.get("storageSize"), "indexes": st.get("totalIndexSize")}
print(json.dumps({"mongo_idle_ops_per_s": bench.rate_delta(a, b), "docker": [s1, s2], "db_size_on_disk": dbs,
                  "collections": dict(sorted(colls.items(), key=lambda kv: -(kv[1]["storage"] or 0))[:25])}, indent=1))
PY
cat $R/idle.json | head -40
