FILES="-f base.yml -f flink.yml"
COLL=views.flink_player_360
start_pipeline() {
  docker compose $FILES up -d kafka connect jobmanager taskmanager
  docker compose $FILES exec -T -u root jobmanager chown -R flink:flink /flink-ckpt
  until curl -fs 127.0.0.1:8083/connectors >/dev/null; do sleep 2; done
  curl -fsS -X POST -H 'Content-Type: application/json' --data @flink/pg.json 127.0.0.1:8083/connectors; echo
  curl -fsS -X POST -H 'Content-Type: application/json' --data @flink/mysql.json 127.0.0.1:8083/connectors; echo
  until curl -fs 127.0.0.1:8081/overview | grep -q '"slots-total":4'; do sleep 2; done
  sleep 10   # let Debezium create the topics before Flink subscribes
  docker compose $FILES exec -T jobmanager ./bin/sql-client.sh -f /job/job.sql
}
KILL_CMD="docker kill -s KILL bench-taskmanager-1"
START_CMD="docker start bench-taskmanager-1"
