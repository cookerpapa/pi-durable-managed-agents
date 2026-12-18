# Worker capacity under fixed arrivals and synchronized responses

Fixed limits and immediate eligibility for safe reclamation remain the defaults. Two Workers with 256 slots each gave the best balance in this particular arrival test. The local controller adjusts future admission and cannot slow replies to requests already in flight.

## Fixed arrivals

The [mixed workload](mixed-load.md) ran on the same Debian 13 host. All arms launched 256 parents over six seconds, waited 15 seconds, then introduced 880 new parents at eight per second for 110 seconds. The generated parent plans matched by profile, index and initial history. Children claimed independent Turns. The generator accelerated outstanding requests only after the measurement ended. The driver launched each Worker in a separate process with its own Kafka producer. The model and Guest were simulated. The test used PostgreSQL 17.12, two Projectors and three Kafka 4.1.1 brokers on the same machine.

The initial and later claim columns measure from scheduled issue through first claim. The later cohort includes the first 640 independent arrivals, all observed before drain. Pending counts refer to the complete 880. Timing columns are p95 in milliseconds. RSS is the largest process sample in MiB. CPU is the sum of average Worker CPU consumption in logical cores.

| Arm | Workers and slots each | Initial claim | Later claim | Pending | Pi commit | Tool start | Projection | Renewal | RSS | CPU |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 1 × 256 fixed | 58.24 | 20,593.93 | 189 | 4.13 | 33.13 | 64.09 | 9.47 | 1,327 | 0.982 |
| B | 1 × 512 fixed | 76.33 | 39.17 | 0 | 12.11 | 95.25 | 63.63 | 26.56 | 1,624 | 1.083 |
| C | 1 × 128 to 512 | 8,026.38 | 23,916.94 | 220 | 4.29 | 30.72 | 63.21 | 10.07 | 1,329 | 0.958 |
| D | 2 × 256 fixed | 43.48 | 24.97 | 0 | 2.28 | 18.65 | 64.20 | 6.84 | 1,150 | 1.270 |
| E | 2 × 128 to 512 | 42.54 | 25.41 | 0 | 2.31 | 18.40 | 64.01 | 6.65 | 1,661 | 1.264 |

A, B and D used the fixed policy at [bb20cda](https://github.com/cookerpapa/pi-durable-managed-agents/tree/bb20cda584354d20eb5e4a45ada3f0b9cade94db). C and E used the adaptive policy with 128 initial slots per Worker, a hard limit of 512 and a 4 GiB RSS budget per process. The budget supplied a pressure signal. It was not an enforced container limit. Each arm was run once. Host load, random identifiers, broker assignment and the pattern of feedback from the simulated tools varied.

Worker B accepted all arrivals during the measurement but its event loop utilization p95 reached 100%. Its tool startup p99 was 182 ms. On C the controller reached 272 slots. It contracted during a period with many queued Sessions. On E the targets reached 256 each, close to the capacity already supplied by D. The difference between D and E is too small to choose a winner on latency.

A follow-up run used one adaptive Worker with a floor of 256 and a hard limit of 512. The initial claim p95 improved to 47.66 ms. Later claims still took 19,096.90 ms at p95, with 181 pending at cutoff. Commit and tool start p95 were 4.48 and 32.50 ms. The local safety signals can limit the rate of admission even while queued work ages. The scheduler needs enough aggregate capacity to serve that demand.

## Wait residency

At a fixed 256 slots on one Worker, holding new waits for 1.5 seconds and letting short waits finish reduced parks in the measurement from 1,203 to 565. Parks followed by another claim of the same Turn within 500 ms fell from 457 to 42. The later cohort's claim p95 increased from 20.59 to 25.24 seconds. The pending count increased from 189 to 210. The residence experiment changes both short-wait interruption and the hold after sleep. It cannot attribute the difference to one of them individually.

## Synchronized returns

We held the initial 320 model requests until a common deadline one second into the measurement. All responses completed within about 41 ms of that deadline. Extra user interactions were disabled. The test kept the ordinary model and tool paths after this release. The first commit column covers Storage calls started within two seconds of release. The second covers calls begun five seconds after release through the end of the window. Guest start measures the interval from the simulated model response to Guest entry for that response's tool calls. Renewal covers the full measurement window. Units are milliseconds at p95.

| Policy | Commit in first 2 s | Commit after 5 s | Guest start | Renewal |
|---|---:|---:|---:|---:|
| One fixed 512 | 210.47 | 9.71 | 1,480.19 | 460.18 |
| One adaptive 128 to 512 | 219.09 | 5.34 | 1,437.19 | 459.04 |
| Two adaptive 128 to 512 | 101.02 | 2.69 | 1,034.58 | 7.93 |

The warmup let all 320 requests enter the model before the synchronized release. It hides the time needed to reach that occupancy. The adaptive single Worker needed about 29 seconds at p95 to claim its initial load. Even with a very low event loop utilization while waiting, the responses imposed a large burst. All runs drained and verified their final projection positions, tool-result counts and writer epochs. There were no sampled lease expirations. These short experiments cannot establish safe production capacity or long-term memory behavior.

## Reproduction

Use the [isolated benchmark environment](../../test/mixed-load/README.md). Use a fresh output directory each time. For the original fixed controls at bb20cda omit the new options. To measure the fixed path with the current code, use the same hard limit without an initial override.

```sh
arrivals() {
    output="$1"
    shift
    node test/mixed-load/run.mjs --sessions 256 --seed admission --history growing --late-replies \
        --rate 8 --seconds 110 --out "$output" "$@"
    node test/mixed-load/report.mjs "$output"
}
arrivals /tmp/pma-A --slots 256
arrivals /tmp/pma-B --slots 512
arrivals /tmp/pma-C --slots 512 --initial 128
arrivals /tmp/pma-D --workers 2 --slots 256
arrivals /tmp/pma-E --workers 2 --slots 512 --initial 128
arrivals /tmp/pma-C256 --slots 512 --initial 256
arrivals /tmp/pma-hold --slots 256 --hold-ms 1500

wake_batch() {
    output="$1"
    shift
    node test/mixed-load/run.mjs --sessions 320 --slots 512 --warmup 42 --seconds 30 \
        --history mixed --seed wake --burst --out "$output" "$@"
    node test/mixed-load/report.mjs "$output"
}
wake_batch /tmp/pma-burst-B
wake_batch /tmp/pma-burst-C --initial 128
wake_batch /tmp/pma-burst-E --initial 128 --workers 2
```
