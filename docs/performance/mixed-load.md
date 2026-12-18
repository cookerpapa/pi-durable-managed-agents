# Mixed load with real Pi loops

This experiment uses [2f1a1d3](https://github.com/cookerpapa/pi-durable-managed-agents/tree/2f1a1d34d7f06dd21735badf376a63c5a1ad8df6), Pi Durable 1.10.0, Node 24.18.0 and Debian 13. The local Ryzen 9 7945HX host had 32 GiB RAM. PostgreSQL 17.12 used 128 MiB shared buffers, 12 GiB max WAL, fsync and autovacuum on, and a five-minute checkpoint timeout. Three local Kafka 4.1.1 brokers shared the host with PG. The Session topic had 12 partitions, replication factor three and minimum ISR two. Every Worker owned its idempotent producer. Two Projectors executed the shipped SQL and triggers.

The [driver, definitions and limits](../../test/mixed-load/README.md) use two synthetic personal tenants, 32 workspaces, authenticated traffic, streamed model HTTP, scheduled mail, platform commands, sandbox admission, fast replies, durable signals and SSE. Model inference and Guest execution are simulated. The five workload shares are experimental choices. One run per setting is exploratory evidence.

## New work under fixed arrivals

Start 256 parent Sessions over six seconds. After another 15 seconds introduce eight new parents per second for 110 seconds, regardless of prior completions. The same seed sets initial history depth and task mix for each of the 1,136 parents. The growing-history order clusters longer requests towards the end. The same arrival plan can yield different downstream work when capacity differs.

| Workers × slots each | Claim p95 | Peak queued Turns | New parents unclaimed at cutoff | Storage commit p95 | Tool start p95 | Projection p95 | Worker CPU, total |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 × 256 | 19,273 ms | 222 | 191 | 4.29 ms | 31.69 ms | 63.84 ms | 0.985 |
| 2 × 128 | 19,262 ms | 210 | 185 | 1.92 ms | 16.53 ms | 64.11 ms | 1.147 |
| 2 × 256 | 26.54 ms | 1 | 0 | 2.35 ms | 18.46 ms | 64.10 ms | 1.287 |

The first-claim interval starts at the scheduled issue time. Compare the first 640 new arrivals, each with at least 30 seconds left before the drain. All 640 were claimed during the measurement in each arm. The pending count at the end covers all 880 new arrivals. Queued Turns include child work and reactivated Sessions, so their count can differ from pending first claims. The measured projection interval includes publication.

The two 256-slot configurations showed nearly identical first-claim delays. Splitting the slots improved commit and tool startup for work already in progress. At the same process count, expanding to 512 slots removed the observed queue during this window. The driver's issue delay p95 stayed below 10 ms. Each arm recorded four tool errors close to user Stop requests. No unexpected epoch changes or duplicate Guest keys were observed.

This identifies total occupied capacity as the first constraint in this scenario. An expansion rule should consider pending age and occupied slots alongside CPU. The 512-slot arm had spare capacity at the beginning. A longer hold at the same arrival rate may still exhaust that reserve. These samples do not establish a sustainable arrival ceiling or linear scaling.

## Continuation under mixed load

One Worker offered 256 slots. The 330-second window after a six-second ramp and 20-second warmup averaged 240 occupied slots. The initial mix was 51 chat, 77 inspection, 77 change, 38 build and 13 team Sessions. Independent child creation brought the total to 282 working Sessions. First claims, completed Turns and viewer counts refer to the whole trial. Rates below use just the measurement window.

| Measurement | Result |
|---|---:|
| Kafka business records | 1,036.6/s, 1.68 MB/s |
| Model requests started | 66.1/s |
| HTTP request bodies received by the model simulator, completed requests | 29.45 MB/s |
| Simulated Guest starts | 83.4/s |
| Parallel tool responses from the model | 4,204 |
| Image reads | 416 |
| Projected compaction Entries | 338 |
| Worker process CPU | 0.835 logical CPUs |
| Worker RSS, mean and sampled peak | 1,665 and 2,462 MiB |
| WAL insert position advance | 1.105 MiB/s |
| Outstanding operations, sampled peak | 621 |

| Interval | p95 ms | p99 ms |
|---|---:|---:|
| Initial HTTP send to claim | 46.84 | 61.30 |
| Pi Storage commit | 4.02 | 8.07 |
| Worker publication through JS callback | 3.84 | 7.81 |
| Model response complete to Guest start | 27.37 | 60.50 |
| Publication start to projection return | 62.66 | 65.11 |
| Worker renewal | 8.78 | 22.58 |

The run crossed one PG checkpoint. Worker mean RSS went from 965 MiB in the first 30 seconds to 2,007 MiB in the last 30 seconds. There were 79 successful online storage refreshes across the trial. A longer run would be needed to establish a memory plateau. All 373,123 Kafka records were projected, 30,021 tool calls had result Entries, no Guest key was executed twice and pending operations drained. Seven Stops were accepted. The late-reply scenario returned 11 tool errors. All matched simulated Bash delays of 201–591 seconds with results marked unknown close to the 180-second platform deadline. This simulates an unresponsive endpoint. The ordinary simulated provider observes the Guest timeout.

A separate 90-second check with shuffled context depths and ordinary timeout handling gave p95 of 3.31 ms for Pi commit, 23.74 ms for Guest start and 63.06 ms for projection. It varied both order and timeout handling, so it cannot isolate the effect of either.

## Isolated 64-slot probes

Each 45-second sample uses a single Worker and the same history proportions. Team parents can create two additional Sessions each. The profile mix is defined over initial parent Sessions. Model concurrency varies as requests and tools complete. CPU and RSS include the entire Worker process. WAL is cluster-wide. These numbers describe each cohort and should not be added to estimate mixed usage.

| Profile | Mean occupied | Worker CPU | RSS MiB | Guest/s | Kafka records/s | MB/s | WAL MiB/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Chat | 63.2 | 0.216 | 362 | 1.67 | 228 | 0.142 | 0.130 |
| Inspect | 63.6 | 0.346 | 541 | 43.76 | 376 | 0.881 | 0.531 |
| Change | 63.9 | 0.291 | 458 | 25.31 | 326 | 0.410 | 0.276 |
| Build | 64.0 | 0.078 | 234 | 4.00 | 58 | 0.076 | 0.047 |
| Team | 63.8 | 0.313 | 482 | 16.04 | 334 | 0.436 | 0.316 |

## Reproduction

After preparing the [isolated environment](../../test/mixed-load/README.md), use a new output directory for each trial. Run the report tool separately after the trial. The first series used the growing order and injected late Guest replies. Session IDs, random payloads and timing vary between runs.

```sh
node test/mixed-load/run.mjs --seed baseline --history growing --late-replies --warmup 20 --seconds 330 --out /tmp/pma-baseline
node test/mixed-load/run.mjs --seed baseline --seconds 90 --out /tmp/pma-shuffled
for layout in 1-256 2-128 2-256; do
    node test/mixed-load/run.mjs --seed admission --history growing --late-replies --rate 8 --seconds 110 \
        --workers "${layout%-*}" --slots "${layout#*-}" --out "/tmp/pma-$layout"
done
for profile in chat inspect change build team; do
    node test/mixed-load/run.mjs --sessions 64 --profile "$profile" --ramp 3 --warmup 6 --seconds 45 \
        --seed slices --out "/tmp/pma-$profile"
done
node test/mixed-load/report.mjs /tmp/pma-baseline
```
