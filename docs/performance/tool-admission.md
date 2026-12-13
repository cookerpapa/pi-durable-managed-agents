# Remote tool admission on Debian 13

Each sample runs a fresh Session to its first simulated tool call through Pi Durable 1.10.0 and the Kafka storage adapter. The clock starts when the Worker receives the Kafka ACK for the first Task write with the operation memo. It ends when the execution service enters the dispatch callback after a synchronous PostgreSQL reservation. The service receives a loopback HTTP request. No shell command runs. Setup, model time, Kafka publication up to the ACK, HTTP response time and physical execution are outside the interval.

The Projector stayed offline. The test checked that no Task had reached PG. A lane starts its next Session after the preceding Harness parks and closes. Concurrent lanes therefore include Session creation and Kafka writes. They do not represent simultaneous arrivals at the database. Each pass has one warmup per lane and 512 measured operations. These are latency measurements, not a capacity estimate.

On this Debian host both PG 17.12 and Kafka 4.1.1 used an NVMe-backed ext4 filesystem. PG had fsync and synchronous commit enabled. The three local Kafka brokers used 12 partitions, replication factor 3, min ISR 2, acks all and 2 ms linger. One Node 24.12 process shared one producer and a PG pool capped at 40 connections among all Harnesses. The independent HTTP receiver used its own process and a pool capped at 16. The shared control used the same process and pool as the Harnesses. These two changes were tested together.

| Concurrent lanes | Independent P95, ms | Shared P95, ms | Independent P99, ms |
| ---: | --- | --- | --- |
| 1 | 3.872 | 3.625 | 4.773 |
| 16 | 5.362 / 4.735 / 4.803 | 10.055 / 6.625 / 6.305 | 9.801 / 7.208 / 74.018 |
| 64 | 5.370 / 6.706 / 4.876 | 32.113 / 24.113 / 23.843 | 7.477 / 13.231 / 7.472 |

The third 16-lane pass had a 73.805 ms P99 inside the receiver. The underlying cause remains unverified. Workload with the Projector actively competing for PG resources, inter-host latency and Guest start time remain unmeasured. After an immediate PostgreSQL shutdown and recovery the last request returned duplicate.

To reproduce on an isolated test cluster, set PMA_TEST_DATABASE_URL and PMA_TEST_KAFKA_BROKERS. The PG role needs permission to create databases. For the optional crash check, set PMA_TEST_RESTART_POSTGRES to an executable that stops only this disposable PG cluster in immediate mode and restarts it.

```sh
export PMA_TEST_LANES=1,16,64,16,64,16,64
node test/tool-replies/admission.ts
PMA_TEST_SHARED_RECEIVER=1 node test/tool-replies/admission.ts
```

Each latency array reports P50, P95 and P99 in milliseconds. The process clocks use the same host monotonic time base.
