FILES="-f base.yml -f ts.yml"
COLL=views.player_360
start_pipeline() { ./ts/up.sh; docker compose $FILES up -d browser-gateway; }
KILL_CMD="docker kill -s KILL bench-server-1"
START_CMD="docker start bench-server-1; sleep 5; docker restart bench-browser-gateway-1"
