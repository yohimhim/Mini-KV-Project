# Mini-KV Project 2

## 1. Build and Run Instructions

This project builds a multi-threaded in-memory key-value TCP server in C.

### Build the server

```bash
make clean
make
```

This creates the `kvserver` executable.

### Build the benchmark client

```bash
make bench
```

This creates the `bench_client` executable.

### Run the server

```bash
./kvserver <port> <num_workers> <num_buckets> [sweeper_interval_ms]
```

Example:

```bash
./kvserver 9000 8 1024 100
```

Arguments:

- `port`: TCP port for the server
- `num_workers`: number of worker threads
- `num_buckets`: number of hash table buckets
- `sweeper_interval_ms`: optional TTL sweeper interval in milliseconds, default is 500 ms

### Manual testing with netcat

```bash
nc localhost 9000
```

Example commands:

```text
PUT color red
GET color
PUT temp 72 2
GET temp
STATS
QUIT
```

### Run smoke test

```bash
chmod +x test_client.sh
./test_client.sh 9000
```

### Run benchmark client

```bash
./bench_client localhost 9000 <num_clients> <ops_per_client> <read_pct>
```

Example:

```bash
./bench_client localhost 9000 4 10000 90
```

This runs 4 client threads, each doing 10,000 operations, with a workload of 90% GET requests and 10% PUT requests.

---

## 2. Stage Status

### Stage 1 — Sequential TCP Server

Completed. The server creates a TCP listening socket, accepts client connections, reads line-based commands, and supports `GET`, `PUT`, `DEL`, `STATS`, and `QUIT`. Data is stored in an in-memory hash table with chaining. Malformed commands return `ERROR` responses instead of crashing the server.

### Stage 2 — Thread Pool and Bounded Work Queue

Completed. The server creates a fixed number of worker threads at startup. The main thread accepts client connections and places the accepted socket file descriptors into a bounded FIFO work queue. Worker threads remove connection file descriptors from the queue and call `handle_client()`.

### Stage 3 — Reader-Writer Locking

Completed. The shared hash table is protected using a single table-wide `pthread_rwlock_t`. `GET` uses a read lock, while `PUT` and `DEL` use a write lock. Server statistics are protected using a separate `pthread_mutex_t`.

### Stage 4 — TTL Sweeper and STATS

Completed. `PUT` supports an optional TTL value in seconds. Expired keys return `NOT_FOUND` on `GET`. A background sweeper thread wakes up periodically, scans the table, and removes expired entries while holding the table write lock. `STATS` reports keys, hits, misses, puts, deletes, active connections, and uptime.

### Bonus Stage — Persistence

Completed. The server uses an append-only log file named `kvstore.log`. Every successful `PUT` and `DEL` is appended to the log before the response is sent to the client. On startup, the server replays the log to reconstruct the in-memory hash table. For TTL entries, the log stores the absolute expiration timestamp instead of the original TTL seconds. During replay, TTL entries whose expiration time has already passed are dropped.

---

## 3. Design Decisions

### a. Lock Granularity

I used one table-wide reader-writer lock for the hash table. I chose this because it is simple, safe, and easy to explain. A `GET` only reads from the table, so it uses a read lock. This allows multiple `GET` requests to run at the same time. `PUT` and `DEL` modify the table, so they use a write lock. The write lock makes sure no other thread is reading or changing the table while an update is happening. The tradeoff is that this can become a bottleneck when there are many clients, especially when there are many writes. A bucket-level lock design could allow more parallelism because different buckets could be locked separately. However, bucket-level locking would make the code more complex and easier to get wrong. My benchmark showed that performance improved from 1 client to 4 clients, but then dropped at 16 and 64 clients, which shows that the single table-wide lock is correct but can limit scaling.


### b. Worker Pool Sizing

I used a fixed worker thread pool so the server can handle multiple clients at the same time. In Stage 1, the main thread accepted one client and handled that client completely before moving to the next one. That means one slow client could block everyone else. In Stage 2, the main thread only accepts connections and puts the client socket into a bounded work queue. Worker threads remove sockets from the queue and handle the clients. I used 8 workers for my benchmark because it gives the server enough parallelism without creating too many threads. My benchmark showed that throughput improved a lot from 1 client to 4 clients. However, throughput decreased at 16 and 64 clients. This means adding more clients or workers helps at first, but eventually the server has more overhead from scheduling, socket I/O, and lock contention.


### c. Sweeper Coordination

The sweeper thread handles TTL expiration in the background. When a key is stored with a TTL, the server saves an expiration time. A `GET` checks this expiration time and returns `NOT_FOUND` if the key is expired. The sweeper also wakes up periodically and removes expired keys from the table. I used the table write lock when the sweeper deletes entries because deleting an entry changes linked-list pointers and frees memory. Without the write lock, another worker could read an entry while the sweeper is deleting it, which could cause a crash. I chose to release the write lock after each bucket instead of holding it for one long full-table scan. Holding the write lock for the whole sweep could block all `GET`, `PUT`, and `DEL` operations for too long. Locking per bucket keeps deletion safe while reducing long pauses.