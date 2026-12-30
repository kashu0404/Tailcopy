# Speed results

Measured with `./gradlew speedTest` on Kashmala's MacBook Air (Apple silicon). Postgres, Kafka and Debezium ran in Docker on the same laptop.

## Throughput, 2026-12-29

The changes were already waiting in Kafka. Each figure is the middle of 3 runs.

| How changes are saved | Changes a second | Range |
| --- | --- | --- |
| One at a time | 419 | 397 to 436 |
| In batches of up to 500 | 15,617 | 15,019 to 16,041 |

A second run the same evening gave 475 and 17,106.

## Delay from Postgres to DuckDB

200 changes, made one at a time.

| `poll.interval.ms` | Typical (median) | Slowest 5% took at least |
| --- | --- | --- |
| 500 (default) | 441 ms | 940 ms |
| 50 | 70 ms | 124 ms |
