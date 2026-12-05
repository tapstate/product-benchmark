## Steady load steps

| System | offered/s | applied/s | name p50 / p99 s | bet p50 / p99 s | held | Mongo ops per applied event | engine CPU p50 % | mongod CPU p50 % |
|---|---:|---:|---|---|---|---:|---:|---:|
| Tapstate 0.9.0 | 20 | 20 | 0.69 / 1.29 | – / – | no | 82.0 | 67 | – |
| Tapstate 0.9.0 | 50 | 50 | 0.97 / 2.30 | – / – | no | 53.2 | 86 | – |
| Tapstate 0.9.0 | 100 | 99 | 14.10 / 24.96 | – / – | no | 32.6 | 76 | – |
| Debezium + Kafka + Flink SQL | 1000 | 954 | 0.41 / 0.58 | – / – | no | 1.7 | 76 | – |
| Debezium + Kafka + Flink SQL | 3000 | 2489 | 0.38 / 0.62 | – / – | no | 1.4 | 75 | – |
| RisingWave 3.1.2 | 1000 | 954 | 0.66 / 1.05 | – / – | no | 1.2 | 40 | – |
| RisingWave 3.1.2 | 3000 | 2491 | 0.55 / 0.85 | – / – | no | 1.2 | 85 | – |

## Initial load, burst, kill -9

| System | initial load (140k rows) s | correctness cases | burst events | burst drained at /s | kill: worst probe latency s | kill: back to normal after s | kill: new mismatches |
|---|---:|---|---:|---:|---:|---:|---|
| Tapstate 0.9.0 | 64 | None/None | None | – | – | – | None |
| Debezium + Kafka + Flink SQL | 52 | None/None | None | – | – | – | None |
| RisingWave 3.1.2 | 18 | None/None | None | – | – | – | None |

## Failed correctness cases


## Residual mismatches after each check

- Tapstate 0.9.0 check-final.json: {'contacts': 561}
- Tapstate 0.9.0 check-later.json: {'contacts': 561}
- Debezium + Kafka + Flink SQL check-final.json: exact
- RisingWave 3.1.2 check-final.json: exact

## Idle footprint (after initial load)

| System | container | CPU % | memory MiB |
|---|---|---:|---:|
