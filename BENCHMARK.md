# BENCHMARK.md

## Benchmark Setup

I ran the benchmark using my Mini-KV server and `bench_client.c`.

Server command used:

`./kvserver 9000 8 1024 100`

Benchmark command format:

`./bench_client localhost 9000 <num_clients> 10000 90`

This means each client performed 10,000 operations. The workload was 90% GET requests and 10% PUT requests.

## Results

| Concurrent Clients | Ops per Client | Read % | Total Ops | Elapsed Time (s) | Throughput (ops/sec) |
|---:|---:|---:|---:|---:|---:|
| 1  | 10000 | 90 | 10000  | 0.314293 | 31,817.48 |
| 4  | 10000 | 90 | 40000  | 0.187300 | 213,561.54 |
| 16 | 10000 | 90 | 160000 | 0.825039 | 193,930.17 |
| 64 | 10000 | 90 | 640000 | 3.684706 | 173,690.92 |

## Analysis

Throughput improved significantly from 1 client to 4 clients because the worker thread pool allowed multiple client connections to be handled at the same time. The best result was with 4 concurrent clients, reaching about 213,561 operations per second. After that, throughput did not continue to scale linearly. With 16 and 64 clients, throughput decreased because there was more thread scheduling overhead, socket I/O overhead, and lock contention. Since the server uses one table-wide reader-writer lock, PUT operations still require exclusive access to the entire hash table. Overall, the benchmark shows that concurrency helps, but adding too many clients eventually creates more contention instead of better performance.