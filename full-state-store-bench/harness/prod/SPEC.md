# Production-style rerun: 5 EC2 instances (2026-12-04 night)

Same workload, generator, probes, checker and step sequence as the sandbox run (`../bench.py`, `../run.sh`; this folder is `harness/prod/`), but every
stateful component is a production-shaped cluster. One system under test at a time; wipe all data between systems.

## Instances (one VPC subnet as the controller host, one cluster placement group, Ubuntu 24.04, Docker + compose)

| name | type | runs |
|---|---|---|
| cdcbench-src | m6i.2xlarge | PostgreSQL 16, MySQL 8.0 (same flags as ../base.yml), load generator + probes + checker (bench.py) |
| cdcbench-cmp | m6i.2xlarge | the system under test only (see below) |
| cdcbench-n1..n3 | m6i.2xlarge | one mongod (replica set rs0 member), one MinIO node, one Kafka broker each |

All: 200 GB gp3 root, 6000 IOPS, 250 MB/s. Security group: all traffic inside the group, SSH from the controller host.
Tags Name=cdcbench-<role>, Project=cdcbench. All containers use `--network host`; hostnames src, cmp, n1, n2, n3 in
/etc/hosts on every box.

## Shared tier (n1..n3)

- MongoDB 7.0 replica set rs0 = n1,n2,n3, default write concern (majority), journaling on. Every system writes its
  view here; Tapstate also keeps its state and SRS change log here. URI `mongodb://n1:27017,n2:27017,n3:27017/?replicaSet=rs0`.
- MinIO, distributed: `server http://n{1...3}:9000/data{1...2}` (6 drives, erasure coding). Used by Flink (checkpoints)
  and RisingWave (Hummock). Stopped during the Tapstate run.
- Kafka 3.9.1 KRaft, 3 combined broker+controller nodes, default.replication.factor 3, min.insync.replicas 2,
  internal topics RF 3. Used by Flink only. Stopped during the other runs.

## System under test on cmp

- **Tapstate 0.9.0**: the server image (`--network host`), storage setup pointing configuration/cache/master at the
  replica set (`mongodb://n1:27017,n2:27017,n3:27017/<db>?replicaSet=rs0`), sources at host `src`. Same YAML as the demo.
  Run the CLI on cmp. Defaults otherwise.
- **Debezium + Kafka + Flink**: Kafka Connect (debezium/connect:2.7.3.Final) one worker in distributed mode, internal
  topics RF 3, connector topics `topic.creation.default.replication.factor=3`, `partitions=4`; Flink 1.20.3 JobManager +
  one TaskManager (4 slots, 8 GB process, parallelism 4), RocksDB state backend with incremental checkpoints every 10 s to
  `s3://flink/checkpoints` on MinIO (flink-s3-fs-presto plugin, path-style access), exactly-once checkpointing, the
  same `../flink/job-default-materialize.sql` with bootstrap `n1:9092,n2:9092,n3:9092` and the replica-set Mongo URI.
- **RisingWave** (same image tag as the sandbox run, 3.1.2): separate meta, compute (parallelism 4), frontend and
  compactor processes; meta store in a dedicated Postgres on cmp (port 5433); Hummock on MinIO
  (`hummock+minio://...@n1:9000/hummock`). Base the flags on RisingWave's own `docker/docker-compose-distributed.yml`.
  Same `../rw/job.sql` with sources at `src`, mongodb.url the replica-set URI.

## Generator settings

Run bench.py on src with `BENCH_PG_HOST=127.0.0.1 BENCH_MY_HOST=127.0.0.1
BENCH_MONGO=mongodb://n1:27017,n2:27017,n3:27017/?replicaSet=rs0 BENCH_STATS_HOSTS=cmp=ubuntu@cmp,n1=ubuntu@n1,n2=ubuntu@n2,n3=ubuntu@n3`.
Kill -9 targets the processing component on cmp over ssh: Tapstate server; Flink TaskManager; RisingWave compute node.

Rates: Tapstate "10 20 30 40 60 100", kill at 20/s. Flink and RisingWave "300 1000 2000 3000 4000 6000", kill at 500/s.
