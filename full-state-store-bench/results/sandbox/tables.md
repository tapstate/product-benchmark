## Steady load steps

| System | offered/s | applied/s | name p50 / p99 s | bet p50 / p99 s | held | Mongo ops per applied event | engine CPU p50 % | mongod CPU p50 % |
|---|---:|---:|---|---|---|---:|---:|---:|
| Tapstate 0.9.0 | 10 | 10 | 0.70 / 1.32 | 0.35 / 0.61 | yes | 94.6 | 70 | 82 |
| Tapstate 0.9.0 | 20 | 16 | 0.81 / 1.43 | 0.58 / 0.95 | yes | 70.1 | 135 | 84 |
| Tapstate 0.9.0 | 25 | 18 | 0.82 / 1.74 | 0.42 / 1.36 | yes | 64.8 | 69 | 55 |
| Tapstate 0.9.0 | 30 | 25 | 0.84 / 1.70 | 0.76 / 1.56 | yes | 52.9 | 140 | 110 |
| Tapstate 0.9.0 | 40 | 33 | 1.86 / 4.08 | 15.35 / 20.39 | no | 43.9 | 147 | 100 |
| Tapstate 0.9.0 | 50 | 31 | 0.95 / 2.79 | 1.16 / 5.71 | no | 44.4 | 80 | 84 |
| Tapstate 0.9.0 | 100 | 63 | 2.06 / 21.80 | 3.99 / 36.95 | no | 25.8 | 85 | 86 |
| Debezium + Kafka + Flink SQL | 100 | 100 | 0.58 / 0.91 | 0.36 / 0.54 | yes | 3.5 | 28 | 94 |
| Debezium + Kafka + Flink SQL | 300 | 299 | 0.71 / 0.93 | 0.39 / 0.55 | yes | 2.5 | 29 | 62 |
| Debezium + Kafka + Flink SQL | 1000 | 991 | 0.71 / 1.46 | 0.40 / 1.13 | yes | 1.8 | 42 | 98 |
| Debezium + Kafka + Flink SQL | 2000 | 1957 | 6.70 / 10.64 | 3.84 / 6.49 | no | 1.4 | 50 | 119 |
| Debezium + Kafka + Flink SQL | 3000 | 2876 | 24.23 / 36.03 | 16.77 / 24.74 | no | 0.8 | 53 | 106 |
| Debezium + Kafka + Flink SQL | 4000 | 3726 | 61.04 / 75.73 | 54.79 / 70.93 | no | 0.5 | 90 | 119 |
| RisingWave 3.1.2 | 100 | 100 | 0.67 / 1.18 | 0.70 / 1.30 | yes | 1.4 | 23 | 60 |
| RisingWave 3.1.2 | 300 | 299 | 0.63 / 1.18 | 0.74 / 1.51 | yes | 1.1 | 23 | 24 |
| RisingWave 3.1.2 | 1000 | 991 | 0.70 / 1.18 | 1.26 / 1.91 | yes | 1.0 | 53 | 34 |
| RisingWave 3.1.2 | 2000 | 1956 | 0.85 / 1.41 | 1.07 / 1.74 | yes | 1.0 | 86 | 60 |
| RisingWave 3.1.2 | 3000 | 2709 | 1.72 / 5.02 | 1.79 / 5.27 | no | 0.9 | 132 | 64 |
| RisingWave 3.1.2 | 4000 | 3804 | 9.36 / 15.68 | 12.13 / 21.78 | no | 0.7 | 116 | 67 |

## Initial load, burst, kill -9

| System | initial load (140k rows) s | correctness cases | burst events | burst drained at /s | kill: worst probe latency s | kill: back to normal after s | kill: new mismatches |
|---|---:|---|---:|---:|---:|---:|---|
| Tapstate 0.9.0 | 745 | 13/15 | 198137 | 86 | 60.80 | 48.50 | none |
| Debezium + Kafka + Flink SQL | 190 | 15/15 | 218781 | 3153 | 28.20 | 34.30 | none |
| RisingWave 3.1.2 | 15 | 15/15 | 254909 | 4427 | 25.00 | 23.80 | none |

## Failed correctness cases

- Tapstate 0.9.0: contact move: old parent
- Tapstate 0.9.0: bet move: old parent

## Residual mismatches after each check

- Tapstate 0.9.0 check-after-10.json: {'contacts': 18, 'bets_count': 26, 'total_wagered': 26, 'last_game': 2}
- Tapstate 0.9.0 check-after-100.json: {'contacts': 242, 'bets_count': 259, 'total_wagered': 259, 'last_game': 18}
- Tapstate 0.9.0 check-after-25.json: {'contacts': 50, 'bets_count': 71, 'total_wagered': 71, 'last_game': 10}
- Tapstate 0.9.0 check-after-50.json: {'contacts': 117, 'bets_count': 126, 'total_wagered': 126, 'last_game': 12}
- Tapstate 0.9.0 check-after-burst.json: {'contacts': 5535, 'bets_count': 2674, 'total_wagered': 2674}
- Tapstate 0.9.0 check-after-kill.json: {'contacts': 5534, 'bets_count': 2676, 'total_wagered': 2676}
- Debezium + Kafka + Flink SQL check-after-100.json: {'missing_doc': 5}
- Debezium + Kafka + Flink SQL check-after-1000.json: {'missing_doc': 46, 'contacts': 1, 'bets_count': 1, 'total_wagered': 1}
- Debezium + Kafka + Flink SQL check-after-2000.json: {'missing_doc': 14}
- Debezium + Kafka + Flink SQL check-after-300.json: {'missing_doc': 20}
- Debezium + Kafka + Flink SQL check-after-3000.json: exact
- Debezium + Kafka + Flink SQL check-after-4000.json: exact
- Debezium + Kafka + Flink SQL check-after-burst.json: exact
- Debezium + Kafka + Flink SQL check-after-kill.json: exact
- RisingWave 3.1.2 check-after-100.json: exact
- RisingWave 3.1.2 check-after-1000.json: exact
- RisingWave 3.1.2 check-after-2000.json: exact
- RisingWave 3.1.2 check-after-300.json: exact
- RisingWave 3.1.2 check-after-3000.json: exact
- RisingWave 3.1.2 check-after-4000.json: exact
- RisingWave 3.1.2 check-after-burst.json: exact
- RisingWave 3.1.2 check-after-kill.json: exact

## Idle footprint (after initial load)

| System | container | CPU % | memory MiB |
|---|---|---:|---:|
| Tapstate 0.9.0 | bench-browser-gateway-1 | 0.00% | 1.844MiB |
| Tapstate 0.9.0 | bench-server-1 | 49.78% | 1.888GiB |
| Tapstate 0.9.0 | bench-postgres-1 | 0.00% | 57.09MiB |
| Tapstate 0.9.0 | bench-mongo-1 | 12.81% | 1.12GiB |
| Tapstate 0.9.0 | bench-mysql-1 | 2.33% | 445.3MiB |
| Debezium + Kafka + Flink SQL | bench-connect-1 | 5.06% | 1.01GiB |
| Debezium + Kafka + Flink SQL | bench-taskmanager-1 | 5.01% | 1009MiB |
| Debezium + Kafka + Flink SQL | bench-jobmanager-1 | 1.21% | 491.4MiB |
| Debezium + Kafka + Flink SQL | bench-kafka-1 | 7.80% | 471.9MiB |
| Debezium + Kafka + Flink SQL | bench-postgres-1 | 0.00% | 54.73MiB |
| Debezium + Kafka + Flink SQL | bench-mysql-1 | 0.51% | 433.9MiB |
| Debezium + Kafka + Flink SQL | bench-mongo-1 | 13.95% | 494.8MiB |
| RisingWave 3.1.2 | bench-risingwave-1 | 11.74% | 431.2MiB |
| RisingWave 3.1.2 | bench-postgres-1 | 0.05% | 54.93MiB |
| RisingWave 3.1.2 | bench-mysql-1 | 1.37% | 437.7MiB |
| RisingWave 3.1.2 | bench-mongo-1 | 49.19% | 105.8MiB |
