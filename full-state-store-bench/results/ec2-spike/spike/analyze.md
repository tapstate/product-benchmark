## Steady load steps

| System | offered/s | applied/s | name p50 / p99 s | bet p50 / p99 s | held | Mongo ops per applied event | engine CPU p50 % | mongod CPU p50 % |
|---|---:|---:|---|---|---|---:|---:|---:|
| Tapstate 0.9.0 | 20 | 20 | 0.59 / 1.22 | 0.32 / 0.71 | yes | 103.0 | 85 | – |
| Tapstate 0.9.0 | 50 | 50 | 0.79 / 1.48 | 0.50 / 1.15 | yes | 58.0 | 82 | – |
| Tapstate 0.9.0 | 100 | 100 | 3.75 / 6.48 | 13.87 / 17.95 | no | 37.3 | 94 | – |
| Debezium + Kafka + Flink SQL | 1000 | 985 | 0.60 / 0.92 | 0.32 / 0.64 | yes | 5.1 | 139 | – |
| Debezium + Kafka + Flink SQL | 3000 | 2807 | 1.43 / 1.95 | 0.96 / 1.45 | yes | 3.3 | 104 | – |
| RisingWave 3.1.2 | 1000 | 985 | 0.67 / 1.16 | 1.12 / 1.92 | yes | 1.1 | 53 | – |
| RisingWave 3.1.2 | 3000 | 2809 | 0.67 / 1.07 | 0.85 / 1.46 | yes | 0.9 | 112 | – |

## Initial load, burst, kill -9

| System | initial load (140k rows) s | correctness cases | burst events | burst drained at /s | kill: worst probe latency s | kill: back to normal after s | kill: new mismatches |
|---|---:|---|---:|---:|---:|---:|---|
| Tapstate 0.9.0 | 191 | None/None | None | – | – | – | None |
| Debezium + Kafka + Flink SQL | 69 | None/None | None | – | – | – | None |
| RisingWave 3.1.2 | 22 | None/None | None | – | – | – | None |

## Failed correctness cases


## Residual mismatches after each check

- Tapstate 0.9.0 check-final.json: {'contacts': 244, 'bets_count': 286, 'total_wagered': 286, 'last_game': 1}
- Debezium + Kafka + Flink SQL check-final.json: exact
- RisingWave 3.1.2 check-final.json: exact

## Idle footprint (after initial load)

| System | container | CPU % | memory MiB |
|---|---|---:|---:|
