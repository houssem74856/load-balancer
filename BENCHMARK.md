# Benchmarks

## Environment

- Machine: Fedora Linux, 4 cores
- Load generator: `oha`
- Backends: `examples/bench_backend.rs` (3 instances, ports 8000-8002, addresses `127.0.0.1`)
- Commit: 3d84e83

note: `oha`, LB and backends all run on the same machine and share cores.

## 1. LB overhead

oha:
30s, 50 connections, closed loop

lb:
RUST_LOG=error LB_PICKER=round-robin

backends:
delay: 0ms

```bash
oha -z 30s -c 50 --no-tui http://127.0.0.1:8000/data | grep -E 'Requests/sec|50.00%|99.00%|99.90%|Success rate' # direct
oha -z 30s -c 50 --no-tui http://127.0.0.1:3000/data | grep -E 'Requests/sec|50.00%|99.00%|99.90%|Success rate' # via LB
```

|                   | RPS    | p50     | p99     | p99.9   |
| ----------------- | ------ | ------- | ------- | ------- |
| direct to backend | 80,859 | 0.56 ms | 1.87 ms | 3.64 ms |
| via LB            | 30,840 | 1.49 ms | 4.10 ms | 6.34 ms |

## 2. Testing different concurrency levels

oha:
20s per level, closed loop

lb:
RUST_LOG=error LB_PICKER=round-robin

backends:
delay: 5ms

```bash
for c in 10 25 50 100 200 300 500; do
  echo "c=$c"
  oha -z 20s -c $c --no-tui http://127.0.0.1:3000/data | grep -E 'Requests/sec|50.00%|99.00%|99.90%|Success rate'
done
```

| connections | RPS    | p50     | p99     | p99.9   |
| ----------- | ------ | ------- | ------- | ------- |
| 10          | 1,342  | 7.3 ms  | 10.0 ms | 12.6 ms |
| 25          | 3,393  | 7.1 ms  | 10.8 ms | 13.1 ms |
| 50          | 6,324  | 7.2 ms  | 14.1 ms | 17.6 ms |
| 100         | 11,755 | 7.3 ms  | 20.3 ms | 25.4 ms |
| 200         | 23,394 | 7.8 ms  | 19.6 ms | 26.1 ms |
| 300         | 30,932 | 9.3 ms  | 17.2 ms | 27.1 ms |
| 500         | 27,108 | 17.7 ms | 33.3 ms | 47.3 ms |

## 3. Testing different RPS (requests/second) rates

oha:
20s per rate, 200 connections, open loop

lb:
RUST_LOG=error LB_PICKER=round-robin

backends:
delay: 5ms

```bash
for q in 2000 5000 8000 11000 15000; do
  echo "q=$q"
  oha -z 20s -c 200 -q $q --latency-correction --no-tui http://127.0.0.1:3000/data | grep -E 'Requests/sec|50.00%|99.00%|99.90%|Success rate'
done
```

| target rate | p50     | p99     | p99.9   |
| ----------- | ------- | ------- | ------- |
| 2,000       | 6.9 ms  | 10.7 ms | 14.3 ms |
| 5,000       | 7 ms    | 20.6 ms | 33.8 ms |
| 8,000       | 10.2 ms | 47.2 ms | 58.8 ms |
| 11,000      | 11.1 ms | 57.9 ms | 65.1 ms |
| 15,000      | 15.2 ms | 57.1 ms | 62.7 ms |

## 4. RoundRobin vs P2C peak-EWMA

### first test with three identical backends

oha:
30s, 200 connections, 8000 requests/second, open loop

lb:
one time: RUST_LOG=error LB_PICKER=round-robin
anoher time like this: RUST_LOG=error LB_PICKER=p2c

backends:
delay: 5ms

```bash
oha -z 30s -c 200 -q 8000 --latency-correction --no-tui http://127.0.0.1:3000/data
```

| percentile | round-robin | P2C + Peak EWMA |
| ---------- | ----------- | --------------- |
| p10        | 6.3 ms      | 6.3 ms          |
| p25        | 6.8 ms      | 6.8 ms          |
| p50        | 8.3 ms      | 8.7 ms          |
| p75        | 21.8 ms     | 23.4 ms         |
| p90        | 33.8 ms     | 33.7 ms         |
| p95        | 39.1 ms     | 38.5 ms         |
| p99        | 47.8 ms     | 46.3 ms         |
| p99.9      | 57.5 ms     | 54.8 ms         |

### second test with three backends where one of them is slow

oha:
30s, 200 connections, 4000 requests/second, open loop

lb:
one time: RUST_LOG=error LB_PICKER=round-robin
anoher time like this: RUST_LOG=error LB_PICKER=p2c

backends:
backend 1 delay: 5ms
backend 2 delay: 5ms
backend 3 delay: 50ms

```bash
oha -z 30s -c 200 -q 4000 --latency-correction --no-tui http://127.0.0.1:3000/data
```

| percentile | round-robin | P2C + Peak EWMA |
| ---------- | ----------- | --------------- |
| p10        | 6.3 ms      | 6.3 ms          |
| p25        | 6.8 ms      | 6.7 ms          |
| p50        | 7.5 ms      | 7.2 ms          |
| p75        | **51.6 ms** | **8.0 ms**      |
| p90        | **52.4 ms** | **10.0 ms**     |
| p95        | **53.2 ms** | **11.5 ms**     |
| p99        | 55.9 ms     | 52.3 ms         |
| p99.9      | 62.4 ms     | 56.8 ms         |

## 5. Backend failure

oha:
30s, 200 connections, 4000 requests/second, open loop

lb:
RUST_LOG=error LB_PICKER=round-robin

backends:
delay: 5ms

one backend was killed with Ctrl+C about 10s into the run.

```bash
oha -z 30s -c 200 -q 4000 --latency-correction --no-tui http://127.0.0.1:3000/data | grep -E 'Success rate|Requests/sec|99.00%|\[[0-9]+\]' # GET
oha -z 30s -c 200 -q 4000 --latency-correction --no-tui -m POST -d hello http://127.0.0.1:3000/data | grep -E 'Success rate|Requests/sec|99.00%|\[[0-9]+\]' # POST
```

| method               | requests | 502 | other errors | p99     |
| -------------------- | -------- | --- | ------------ | ------- |
| GET (retriable)      | 119,986  | 0   | 0            | 27.2 ms |
| POST (not retriable) | 119,973  | 11  | 0            | 28.5 ms |

- GET: no request failed because the LB retries on another backend.
- POST: post requests are never retried, so every request sent to that specific backend between the cntrl+c and the backend being marked unhealthy (happens after 3 consecutive failures) failed. That gives 11 failures. After that, traffic went to the two remaining backends.

## 6. Soak test

oha:
10min, 200 connections, 4000 requests/second, open loop

lb:
RUST_LOG=error LB_PICKER=round-robin

backends:
delay: 5ms

`pgrep -f load-balancer` to find the LB process ID, then replace `PID` bellow with it.

start recording the lb process stats (memory usage and open file descriptors) in soak.log:

```bash
while sleep 10; do
  echo "$(date '+%Y-%m-%d %H:%M:%S') $(grep VmRSS /proc/PID/status) fds=$(ls /proc/PID/fd | wc -l)"
done >> tests/logs/soak.log
```

then start the load generator 10min run:

```bash
oha -z 10m -c 200 -q 4000 --latency-correction --no-tui http://127.0.0.1:3000/data
```

after the load generator run finishes, stop the stats thing and inspect soak.log for any anomalous behavior (mostly compare the start with end)

| moment                      | RSS     | open fds |
| --------------------------- | ------- | -------- |
| before the load             | 20.0 MB | 157      |
| right after the load starts | 20.2 MB | 376      |
| end of the load             | 20.7 MB | 370      |
| load finished               | 20.7 MB | 163      |

- **Memory:** it jumped about 0.2 MB when the load started and about 0.5 MB more by the end. No sign of a leak at this duration.
- **File descriptors:** they stayed between about 300 and 385 during the load and did not climb. After the load stopped they dropped to 163, which is 6 more than the starting value of 157.
