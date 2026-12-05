FILES="-f base.yml -f rw.yml"
COLL=views.rw_player_360
start_pipeline() {
  docker compose $FILES up -d risingwave
  until psql -h 127.0.0.1 -p 4566 -U root -d dev -c 'select 1' >/dev/null 2>&1; do sleep 2; done
  psql -h 127.0.0.1 -p 4566 -U root -d dev -v ON_ERROR_STOP=1 -f rw/job.sql
}
KILL_CMD="docker kill -s KILL bench-risingwave-1"
START_CMD="docker start bench-risingwave-1"
