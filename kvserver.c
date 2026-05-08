#define _XOPEN_SOURCE 700

/*
 * kvserver.c -- Mini-KV server entry point
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * Starter scaffolding: this file gives you a working TCP listener and an
 * argument parser. Everything else -- accept loop, protocol, hash table,
 * thread pool, RW locking, TTL sweeper -- is yours to write.
 *
 * Build: run `make` in this directory. See the provided Makefile.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <time.h>
#include <pthread.h>

#include "kv.h"


/* -------- Globals ------------------------------------------------------- */

static volatile sig_atomic_t g_shutdown = 0;
static kv_table_t g_table; // in-memory key-value store
static kv_stats_t g_stats; //stores stats like hits, misses, puts, del, and active connections

/* Bonus stage: append-only persistence log */
#define WAL_PATH "kvstore.log"
static FILE *g_wal = NULL;

static work_queue_t g_queue; // shared work queue
static pthread_t *g_workers = NULL; // array of worker thread IDs
static int g_num_workers = 0; // sotres how many workers we created so we can join them during shutdown

static pthread_t g_sweeper; // the sweeper thread ID
static int g_sweeper_started = 0; // whether we successfully created it
static int g_sweeper_interval_ms = 500; // how often the sweeper wakes up

static int wal_append_put(const char *key, const char *value, time_t expires_at);
static int wal_append_del(const char *key);
static int wal_replay(kv_table_t *table, const char *path);

static void sigint_handler(int sig) {
    (void)sig;
    g_shutdown = 1;
}

/* -------- Hash Table helpers ------------------------------------------------ */

// converts a string key into a number, then I mod by the number of buckets to choose the bucket.
static unsigned long hash_key(const char *key) {
    unsigned long hash = 5381;
    int c;

    while ((c = (unsigned char)*key++) != '\0') {
        hash = ((hash << 5) + hash) + (unsigned long)c;
    }

    return hash;
}

// creates the bucket array
static int table_init(kv_table_t *table, size_t num_buckets) {
    table->buckets = calloc(num_buckets, sizeof(kv_entry_t *));

    if (table->buckets == NULL) {
        return -1;
    }

    table->num_buckets = num_buckets;
    table->num_keys = 0;

    if (pthread_rwlock_init(&table->lock, NULL) != 0) { // creates the reader-writer lock
        free(table->buckets);
        table->buckets = NULL;
        table->num_buckets = 0;
        table->num_keys = 0;
        return -1;
    }

    return 0;
}

// walks through every bucket and frees every entry
static void table_free(kv_table_t *table) {
    size_t i;

    if (table == NULL || table->buckets == NULL) {
        return;
    }

    for (i = 0; i < table->num_buckets; i++) {
        kv_entry_t *cur = table->buckets[i];

        while (cur != NULL) {
            kv_entry_t *next = cur->next;
            free(cur);
            cur = next;
        }
    }

    free(table->buckets);
    table->buckets = NULL;
    table->num_buckets = 0;
    table->num_keys = 0;

    pthread_rwlock_destroy(&table->lock); 
}

// searches for a key
static kv_entry_t *table_find(kv_table_t *table, const char *key) {
    size_t bucket = hash_key(key) % table->num_buckets;
    kv_entry_t *cur = table->buckets[bucket];

    while (cur != NULL) {
        if (strcmp(cur->key, key) == 0) {
            return cur;
        }

        cur = cur->next;
    }

    return NULL;
}

// stage 4: helper that checks if the entry has a TTL, and if the current time is past the expiration date
static int entry_is_expired(kv_entry_t *entry, time_t now) {
    return entry->has_ttl && entry->expires_at <= now;
}

// uses table_find, if found VALUE red, if not found: NOT_FOUND
static int table_get(kv_table_t *table, const char *key, char *out, size_t out_cap) {
    time_t now = time(NULL);
    kv_entry_t *entry = table_find(table, key);

    if (entry == NULL) {
        return -1;
    }

    // stage 4
    // if the key exists but is expired, NOT_FOUND
    // The sweeper thread will remove it later
    if (entry_is_expired(entry, now)) {
        return -1;
    }

    snprintf(out, out_cap, "%s", entry->value);
    return 0;
}

static int table_put_expires(kv_table_t *table, const char *key, const char *value, time_t expires_at) {
    kv_entry_t *entry = table_find(table, key);
    size_t bucket;

    /*
     * If the key already exists, update the value and expiration.
     */
    if (entry != NULL) {
        snprintf(entry->value, sizeof(entry->value), "%s", value);

        if (expires_at > 0) {
            entry->has_ttl = 1;
            entry->expires_at = expires_at;
        } else {
            entry->has_ttl = 0;
            entry->expires_at = 0;
        }

        return 0;
    }

    /*
     * Otherwise, create a new hash table entry.
     */
    entry = calloc(1, sizeof(*entry));

    if (entry == NULL) {
        return -1;
    }

    snprintf(entry->key, sizeof(entry->key), "%s", key);
    snprintf(entry->value, sizeof(entry->value), "%s", value);

    if (expires_at > 0) {
        entry->has_ttl = 1;
        entry->expires_at = expires_at;
    } else {
        entry->has_ttl = 0;
        entry->expires_at = 0;
    }

    bucket = hash_key(key) % table->num_buckets;

    entry->next = table->buckets[bucket];
    table->buckets[bucket] = entry;
    table->num_keys++;

    return 0;
}

static int table_put(kv_table_t *table, const char *key, const char *value, int ttl_seconds) {
    time_t expires_at = 0;

    if (ttl_seconds > 0) {
        expires_at = time(NULL) + ttl_seconds;
    }

    return table_put_expires(table, key, value, expires_at);
}
// deletes a key from linked-list
static int table_del(kv_table_t *table, const char *key) {
    size_t bucket = hash_key(key) % table->num_buckets;
    kv_entry_t *cur = table->buckets[bucket];
    kv_entry_t *prev = NULL;

    while (cur != NULL) {
        if (strcmp(cur->key, key) == 0) {
            if (prev == NULL) {
                table->buckets[bucket] = cur->next;
            } else {
                prev->next = cur->next;
            }

            free(cur);
            table->num_keys--;
            return 0;
        }

        prev = cur;
        cur = cur->next;
    }

    return -1;
}

// sweeper walks through every bucket and removes expired keys
static void table_sweep_expired(kv_table_t *table) {
    size_t i;
    time_t now = time(NULL);

    /*
     * We lock one bucket-scan at a time.
     *
     * Important:
     * We still use the table-wide write lock, but we release it after
     * each bucket so workers are not blocked for one giant full-table scan.
     */
    for (i = 0; i < table->num_buckets; i++) {
        kv_entry_t *cur;
        kv_entry_t *prev;

        pthread_rwlock_wrlock(&table->lock);

        cur = table->buckets[i];
        prev = NULL;

        while (cur != NULL) {
            if (entry_is_expired(cur, now)) {
                kv_entry_t *dead = cur;

                if (prev == NULL) {
                    table->buckets[i] = cur->next;
                } else {
                    prev->next = cur->next;
                }

                cur = cur->next;
                free(dead);
                table->num_keys--;
            } else {
                prev = cur;
                cur = cur->next;
            }
        }

        pthread_rwlock_unlock(&table->lock);
    }
}

static void sleep_ms(int ms) {
    struct timespec ts;

    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;

    while (nanosleep(&ts, &ts) < 0) {
        if (errno != EINTR || g_shutdown) {
            break;
        }
    }
}

static void *sweeper_main(void *arg) {
    (void)arg;

    while (!g_shutdown) {
        sleep_ms(g_sweeper_interval_ms);

        if (g_shutdown) {
            break;
        }

        table_sweep_expired(&g_table);
    }

    return NULL;
}

/* -------- Work queue helpers: Stage 2 ----------------------------------- */

// creates the queue array and initializes the synchronization tools
static int queue_init(work_queue_t *q, int capacity) {
    q->fds = calloc((size_t)capacity, sizeof(int)); // creates the array where client sockets wait

    if (q->fds == NULL) {
        return -1;
    }

    q->capacity = capacity;
    q->count = 0;
    q->head = 0;
    q->tail = 0;
    q->closed = 0;

    // lock and condition variables below
    if (pthread_mutex_init(&q->mutex, NULL) != 0) {
        free(q->fds);
        q->fds = NULL;
        return -1;
    }

    if (pthread_cond_init(&q->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&q->mutex);
        free(q->fds);
        q->fds = NULL;
        return -1;
    }

    if (pthread_cond_init(&q->not_full, NULL) != 0) {
        pthread_cond_destroy(&q->not_empty);
        pthread_mutex_destroy(&q->mutex);
        free(q->fds);
        q->fds = NULL;
        return -1;
    }

    return 0;
}

static void queue_destroy(work_queue_t *q) {
    if (q == NULL) {
        return;
    }

    pthread_cond_destroy(&q->not_full);
    pthread_cond_destroy(&q->not_empty);
    pthread_mutex_destroy(&q->mutex);

    free(q->fds);
    q->fds = NULL;
    q->capacity = 0;
    q->count = 0;
    q->head = 0;
    q->tail = 0;
    q->closed = 1;
}

static int queue_push(work_queue_t *q, int fd) {
    pthread_mutex_lock(&q->mutex);

    /*
     * If queue is full, main thread waits until a worker removes something.
     */
    while (q->count == q->capacity && !q->closed && !g_shutdown) {
        pthread_cond_wait(&q->not_full, &q->mutex);
    }

    if (q->closed || g_shutdown) {
        pthread_mutex_unlock(&q->mutex);
        return -1;
    }

    q->fds[q->tail] = fd;
    q->tail = (q->tail + 1) % q->capacity;
    q->count++;

    /*
     * Wake up one sleeping worker because queue now has work.
     */
    pthread_cond_signal(&q->not_empty);

    pthread_mutex_unlock(&q->mutex);
    return 0;
}

static int queue_pop(work_queue_t *q, int *out_fd) {
    pthread_mutex_lock(&q->mutex);

    // if queue is empty, worker waits until main thread adds something.
    while (q->count == 0 && !q->closed && !g_shutdown) {
        pthread_cond_wait(&q->not_empty, &q->mutex);
    }

    
    // if shutdown happened and no work is left, worker should exit.
    if (q->count == 0 && (q->closed || g_shutdown)) {
        pthread_mutex_unlock(&q->mutex);
        return -1;
    }

    *out_fd = q->fds[q->head];
    q->head = (q->head + 1) % q->capacity;
    q->count--;

    // wake up main thread if it was waiting because queue was full.
    pthread_cond_signal(&q->not_full);

    pthread_mutex_unlock(&q->mutex);
    return 0;
}

static void queue_close(work_queue_t *q) {
    pthread_mutex_lock(&q->mutex);

    q->closed = 1;

    /*
     * Wake everyone:
     * - workers waiting on not_empty
     * - main possibly waiting on not_full
     */
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);

    pthread_mutex_unlock(&q->mutex);
}

static void *worker_main(void *arg) {
    (void)arg;

    while (1) {
        int conn_fd;

        if (queue_pop(&g_queue, &conn_fd) < 0) {
            break;
        }

        handle_client(conn_fd);
        close(conn_fd);
    }

    return NULL;
}

/* -------- Socket sending helpers ------------------------------------------------ */

static int send_all(int fd, const char *msg) {
    size_t total = 0;
    size_t len = strlen(msg);

    while (total < len) {
        ssize_t n = send(fd, msg + total, len - total, 0);

        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        if (n == 0) {
            return -1;
        }

        total += (size_t)n;
    }

    return 0;
}

static void send_error(int fd, const char *msg) {
    char response[128];

    snprintf(response, sizeof(response), "ERROR %s\n", msg);
    (void)send_all(fd, response);
}

/* -------- Socket helpers ------------------------------------------------ */

/* Create a listening TCP socket bound to the given port. Returns fd or -1. */
static int make_listen_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }
    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        close(fd);
        return -1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons((uint16_t)port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        return -1;
    }
    if (listen(fd, 64) < 0) {
        perror("listen");
        close(fd);
        return -1;
    }
    return fd;
}

/* -------- Socket reading helpers ------------------------------------------------ */


// reads one line from a socket
static ssize_t recv_line(int fd, char *buf, size_t cap) {
    size_t len = 0;

    if (cap == 0) {
        return -1;
    }

    while (1) {
        char c;
        ssize_t n = recv(fd, &c, 1, 0);

        if (n == 0) {
            // client closed the connections
            if (len == 0) {
                return 0;
            }

            break;
        }

        if (n < 0) {
            /*
             * If recv was interrupted by a signal, try again.
             */
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        /*
         * End of command line.
         */
        if (c == '\n') {
            break;
        }

        /*
         * If the line is too long, drain until newline so the next command
         * starts cleanly.
         */
        if (len + 1 >= cap) {
            while ((n = recv(fd, &c, 1, 0)) > 0 && c != '\n') {}

            buf[0] = '\0';
            return -2;
        }

        buf[len] = c;
        len++;
    }

    if (len > 0 && buf[len - 1] == '\r') {
        len--;
    }

    buf[len] = '\0';
    return (ssize_t)len;
}

/* -------- Stats helpers: Stage 3 --------------------------------------- */

static int stats_init(kv_stats_t *stats) {
    memset(stats, 0, sizeof(*stats));
    stats->start_time = time(NULL);

    if (pthread_mutex_init(&stats->mutex, NULL) != 0) {
        return -1;
    }

    return 0;
}

static void stats_destroy(kv_stats_t *stats) {
    pthread_mutex_destroy(&stats->mutex);
}

static void stats_inc_hits(void) {
    pthread_mutex_lock(&g_stats.mutex);
    g_stats.hits++;
    pthread_mutex_unlock(&g_stats.mutex);
}

static void stats_inc_misses(void) {
    pthread_mutex_lock(&g_stats.mutex);
    g_stats.misses++;
    pthread_mutex_unlock(&g_stats.mutex);
}

static void stats_inc_puts(void) {
    pthread_mutex_lock(&g_stats.mutex);
    g_stats.puts++;
    pthread_mutex_unlock(&g_stats.mutex);
}

static void stats_inc_dels(void) {
    pthread_mutex_lock(&g_stats.mutex);
    g_stats.dels++;
    pthread_mutex_unlock(&g_stats.mutex);
}

static void stats_inc_active_conns(void) {
    pthread_mutex_lock(&g_stats.mutex);
    g_stats.active_conns++;
    pthread_mutex_unlock(&g_stats.mutex);
}

static void stats_dec_active_conns(void) {
    pthread_mutex_lock(&g_stats.mutex);
    if (g_stats.active_conns > 0) {
        g_stats.active_conns--;
    }
    pthread_mutex_unlock(&g_stats.mutex);
}

/* -------- Command handlers --------------------------------------------------- */

static int valid_token(const char *s, size_t max_len) {
    size_t len;

    if (s == NULL) {
        return 0;
    }

    len = strlen(s);

    return len > 0 && len <= max_len;
}

static void handle_get(int fd, char *saveptr) {
    char *key = strtok_r(NULL, " \t", &saveptr);
    char *extra = strtok_r(NULL, " \t", &saveptr);
    char value[MAX_VAL_LEN + 1];
    int found;

    if (key == NULL || extra != NULL || !valid_token(key, MAX_KEY_LEN)) {
        send_error(fd, "bad-get");
        return;
    }

    /*
     * Stage 3:
     * GET only reads the hash table, so it uses the read lock.
     * Multiple GET operations can hold this lock at the same time.
     */
    pthread_rwlock_rdlock(&g_table.lock);
    found = table_get(&g_table, key, value, sizeof(value));
    pthread_rwlock_unlock(&g_table.lock);

    if (found == 0) {
        char response[MAX_VAL_LEN + 16];

        snprintf(response, sizeof(response), "VALUE %s\n", value);
        (void)send_all(fd, response);
        stats_inc_hits();
    } else {
        (void)send_all(fd, RESP_NOTFOUND);
        stats_inc_misses();
    }
}

static void handle_put(int fd, char *saveptr) {
    char *key = strtok_r(NULL, " \t", &saveptr);
    char *value = strtok_r(NULL, " \t", &saveptr);
    char *ttl_str = strtok_r(NULL, " \t", &saveptr);
    char *extra = strtok_r(NULL, " \t", &saveptr);

    int ttl_seconds = 0;
    time_t expires_at = 0;
    int result;

    if (key == NULL || value == NULL || extra != NULL ||
        !valid_token(key, MAX_KEY_LEN) ||
        !valid_token(value, MAX_VAL_LEN)) {
        send_error(fd, "bad-put");
        return;
    }
    
    // stage 4
    // PUT can now have a ttl (time to live)
    if (ttl_str != NULL) {
        char *endptr = NULL;
        long ttl;

        errno = 0;
        ttl = strtol(ttl_str, &endptr, 10);

        if (errno != 0 || endptr == ttl_str || *endptr != '\0' || ttl <= 0) {
            send_error(fd, "bad-ttl");
            return;
        }

        ttl_seconds = (int)ttl;
    }

    if (ttl_seconds > 0) {
        expires_at = time(NULL) + ttl_seconds;
    }

    /*
     * Stage 3:
     * PUT modifies the hash table, so it needs the write lock.
     * While this lock is held, no other GET/PUT/DEL can access the table.
     */
    pthread_rwlock_wrlock(&g_table.lock);
    result = table_put(&g_table, key, value, ttl_seconds);

    if (result == 0) {
        result = wal_append_put(key, value, expires_at);
    }

    pthread_rwlock_unlock(&g_table.lock);

    if (result == 0) {
        stats_inc_puts();
        (void)send_all(fd, RESP_OK);
    } else {
        send_error(fd, "out-of-memory");
    }
}

static void handle_del(int fd, char *saveptr) {
    char *key = strtok_r(NULL, " \t", &saveptr);
    char *extra = strtok_r(NULL, " \t", &saveptr);
    int result;

    if (key == NULL || extra != NULL || !valid_token(key, MAX_KEY_LEN)) {
        send_error(fd, "bad-del");
        return;
    }

    /*
     * Stage 3:
     * DEL modifies the linked list, so it also needs the write lock.
     */
    pthread_rwlock_wrlock(&g_table.lock);
    result = table_del(&g_table, key);

    if (result == 0) {
        result = wal_append_del(key);
    }

    pthread_rwlock_unlock(&g_table.lock);

    if (result == 0) {
        stats_inc_dels();
        (void)send_all(fd, RESP_OK);
    } else {
        (void)send_all(fd, RESP_NOTFOUND);
    }
}

static void handle_stats(int fd, char *saveptr) {
    char *extra = strtok_r(NULL, " \t", &saveptr);
    time_t now = time(NULL);
    char response[256];

    size_t keys;
    unsigned long hits;
    unsigned long misses;
    unsigned long puts;
    unsigned long dels;
    unsigned long active_conns;
    long uptime;

    if (extra != NULL) {
        send_error(fd, "bad-stats");
        return;
    }

    pthread_rwlock_rdlock(&g_table.lock);
    keys = g_table.num_keys;
    pthread_rwlock_unlock(&g_table.lock);

    pthread_mutex_lock(&g_stats.mutex);
    hits = g_stats.hits;
    misses = g_stats.misses;
    puts = g_stats.puts;
    dels = g_stats.dels;
    active_conns = g_stats.active_conns;
    uptime = (long)(now - g_stats.start_time);
    pthread_mutex_unlock(&g_stats.mutex);

    snprintf(response, sizeof(response),
             "STATS keys=%zu hits=%lu misses=%lu puts=%lu dels=%lu active_conns=%lu uptime_s=%ld\n",
             keys,
             hits,
             misses,
             puts,
             dels,
             active_conns,
             uptime);

    (void)send_all(fd, response);
}

void handle_client(int conn_fd) {
    char line[MAX_LINE_LEN + 2];

    stats_inc_active_conns();

    while (!g_shutdown) {
        char *cmd;
        char *saveptr = NULL;
        ssize_t n = recv_line(conn_fd, line, sizeof(line));

        if (n == 0 || n == -1) {
            break;
        }

        if (n == -2) {
            send_error(conn_fd, "line-too-long");
            continue;
        }

        cmd = strtok_r(line, " \t", &saveptr);

        if (cmd == NULL) {
            send_error(conn_fd, "empty-command");
        } else if (strcmp(cmd, "GET") == 0) {
            handle_get(conn_fd, saveptr);
        } else if (strcmp(cmd, "PUT") == 0) {
            handle_put(conn_fd, saveptr);
        } else if (strcmp(cmd, "DEL") == 0) {
            handle_del(conn_fd, saveptr);
        } else if (strcmp(cmd, "STATS") == 0) {
            handle_stats(conn_fd, saveptr);
        } else if (strcmp(cmd, "QUIT") == 0) {
            char *extra = strtok_r(NULL, " \t", &saveptr);

            if (extra != NULL) {
                send_error(conn_fd, "bad-quit");
            } else {
                (void)send_all(conn_fd, RESP_BYE);
                break;
            }
        } else {
            send_error(conn_fd, "unknown-command");
        }
    }

    stats_dec_active_conns();
}

/* -------- Bonus persistence helpers ------------------------------------ */

static int wal_append_put(const char *key, const char *value, time_t expires_at) {
    if (g_wal == NULL) {
        return -1;
    }

    if (fprintf(g_wal, "PUT %s %s %lld\n",
                key, value, (long long)expires_at) < 0) {
        return -1;
    }

    if (fflush(g_wal) != 0) {
        return -1;
    }

    /*
     * Force the log record to disk.
     * This is slower, but better matches write-ahead persistence behavior.
     */
    if (fsync(fileno(g_wal)) != 0) {
        return -1;
    }

    return 0;
}

static int wal_append_del(const char *key) {
    if (g_wal == NULL) {
        return -1;
    }

    if (fprintf(g_wal, "DEL %s\n", key) < 0) {
        return -1;
    }

    if (fflush(g_wal) != 0) {
        return -1;
    }

    if (fsync(fileno(g_wal)) != 0) {
        return -1;
    }

    return 0;
}

static int wal_valid_token(const char *s, size_t max_len) {
    size_t len;

    if (s == NULL) {
        return 0;
    }

    len = strlen(s);

    return len > 0 && len <= max_len;
}

static void wal_trim_newline(char *line) {
    size_t len = strlen(line);

    while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) {
        line[len - 1] = '\0';
        len--;
    }
}

static int wal_replay(kv_table_t *table, const char *path) {
    FILE *fp;
    char line[MAX_LINE_LEN + 128];
    time_t now = time(NULL);

    fp = fopen(path, "r");

    if (fp == NULL) {
        if (errno == ENOENT) {
            /*
             * No log exists yet. This is okay on the first run.
             */
            return 0;
        }

        perror("fopen replay log");
        return -1;
    }

    while (fgets(line, sizeof(line), fp) != NULL) {
        char *cmd;
        char *saveptr = NULL;

        wal_trim_newline(line);

        cmd = strtok_r(line, " \t", &saveptr);

        if (cmd == NULL) {
            continue;
        }

        if (strcmp(cmd, "PUT") == 0) {
            char *key = strtok_r(NULL, " \t", &saveptr);
            char *value = strtok_r(NULL, " \t", &saveptr);
            char *expires_str = strtok_r(NULL, " \t", &saveptr);
            char *extra = strtok_r(NULL, " \t", &saveptr);
            char *endptr = NULL;
            long long expires_ll;
            time_t expires_at;

            if (key == NULL || value == NULL || expires_str == NULL || extra != NULL ||
                !wal_valid_token(key, MAX_KEY_LEN) ||
                !wal_valid_token(value, MAX_VAL_LEN)) {
                continue;
            }

            errno = 0;
            expires_ll = strtoll(expires_str, &endptr, 10);

            if (errno != 0 || endptr == expires_str || *endptr != '\0' || expires_ll < 0) {
                continue;
            }

            expires_at = (time_t)expires_ll;

            /*
             * If this PUT had a TTL and it already expired while the server
             * was offline, remove the key from the replayed table.
             */
            if (expires_at > 0 && expires_at <= now) {
                (void)table_del(table, key);
            } else {
                if (table_put_expires(table, key, value, expires_at) < 0) {
                    fclose(fp);
                    return -1;
                }
            }
        } else if (strcmp(cmd, "DEL") == 0) {
            char *key = strtok_r(NULL, " \t", &saveptr);
            char *extra = strtok_r(NULL, " \t", &saveptr);

            if (key == NULL || extra != NULL || !wal_valid_token(key, MAX_KEY_LEN)) {
                continue;
            }

            (void)table_del(table, key);
        }
    }

    fclose(fp);
    return 0;
}

/* -------- Entry point --------------------------------------------------- */

static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s <port> <num_workers> <num_buckets> [sweeper_interval_ms]\n"
        "   port                TCP port to listen on (1-65535)\n"
        "   num_workers         number of worker threads (>=1)\n"
        "   num_buckets         hash-table bucket count (>=1)\n"
        "   sweeper_interval_ms default 500\n",
        prog);
}

int main(int argc, char **argv) {
    if (argc < 4 || argc > 5) {
        usage(argv[0]);
        return 1;
    }
    int port         = atoi(argv[1]);
    int num_workers  = atoi(argv[2]);
    int num_buckets  = atoi(argv[3]);
    int sweeper_ms   = (argc == 5) ? atoi(argv[4]) : 500;

    if (port <= 0 || port > 65535 || num_workers < 1 ||
        num_buckets < 1 || sweeper_ms <= 0) {
        usage(argv[0]);
        return 1;
    }

    g_sweeper_interval_ms = sweeper_ms;

    // stage 1: initialize the in-memory hash table
    if (table_init(&g_table, (size_t)num_buckets) < 0) {
        fprintf(stderr, "kvserver: failed to initialize hash table\n");
        return 1;
    }

    /*
    * Bonus stage:
    * Replay the append-only log before starting worker threads.
    */
    if (wal_replay(&g_table, WAL_PATH) < 0) {
        fprintf(stderr, "kvserver: failed to replay persistence log\n");
        table_free(&g_table);
        return 1;
    }

    /*
    * Open the append-only log for future writes.
    */
    g_wal = fopen(WAL_PATH, "a");

    if (g_wal == NULL) {
        perror("fopen persistence log");
        table_free(&g_table);
        return 1;
    }

    // stage 3: now initializes both, the counter values and the stats mutex
    if (stats_init(&g_stats) < 0) {
    fprintf(stderr, "kvserver: failed to initialize stats\n");
    table_free(&g_table);
    return 1;
}

    /*
    * stage 2: initialize bounded work queue.
    *
    * Capacity is 2 * num_workers, which matches the project suggestion.
    */
    int queue_capacity = 2 * num_workers;

    if (queue_init(&g_queue, queue_capacity) < 0) {
        fprintf(stderr, "kvserver: failed to initialize work queue\n");
        table_free(&g_table);
        return 1;
    }

    g_num_workers = num_workers;
    g_workers = calloc((size_t)g_num_workers, sizeof(pthread_t));

    if (g_workers == NULL) {
        fprintf(stderr, "kvserver: failed to allocate worker array\n");
        queue_destroy(&g_queue);
        table_free(&g_table);
        return 1;
    }

    /* Install Ctrl-C handler for clean shutdown. */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* Ignore SIGPIPE: writes to closed sockets should fail with EPIPE, not
     * kill the server. */
    signal(SIGPIPE, SIG_IGN);

    /*
    * Stage 2: spawn worker threads.
    */
    for (int i = 0; i < g_num_workers; i++) {
        if (pthread_create(&g_workers[i], NULL, worker_main, NULL) != 0) {
            fprintf(stderr, "kvserver: failed to create worker thread\n");
            g_shutdown = 1;
            queue_close(&g_queue);

            for (int j = 0; j < i; j++) {
                pthread_join(g_workers[j], NULL);
            }

            free(g_workers);
            g_workers = NULL;
            queue_destroy(&g_queue);
            table_free(&g_table);
            return 1;
        }
    }

    int listen_fd = make_listen_socket(port);

    if (listen_fd < 0) {
        g_shutdown = 1;
        queue_close(&g_queue);

        for (int i = 0; i < g_num_workers; i++) {
            pthread_join(g_workers[i], NULL);
        }

        free(g_workers);
        g_workers = NULL;
        queue_destroy(&g_queue);
        table_free(&g_table);
        return 1;
    }

    /*
    * Stage 4:
    * Start exactly one sweeper thread.
    */
    if (pthread_create(&g_sweeper, NULL, sweeper_main, NULL) != 0) {
        fprintf(stderr, "kvserver: failed to create sweeper thread\n");

        g_shutdown = 1;
        close(listen_fd);
        queue_close(&g_queue);

        for (int i = 0; i < g_num_workers; i++) {
            pthread_join(g_workers[i], NULL);
        }

        free(g_workers);
        g_workers = NULL;

        queue_destroy(&g_queue);
        table_free(&g_table);
        stats_destroy(&g_stats);

        return 1;
    }

g_sweeper_started = 1;

    fprintf(stderr,
        "kvserver: listening on port %d "
        "(workers=%d, buckets=%d, sweeper=%dms)\n",
        port, num_workers, num_buckets, sweeper_ms);

    while (!g_shutdown) {
        int conn_fd = accept(listen_fd, NULL, NULL);

        if (conn_fd < 0) {
            if (errno == EINTR) {
                continue;
            }

            perror("accept");
            break;
        }

        // stage 2: main thread no longer handles the client directly.
        // it puts the client fd into the queue for a worker.
        if (queue_push(&g_queue, conn_fd) < 0) {
            close(conn_fd);
            break;
        }
    }

    // stage 2 shutdown
    g_shutdown = 1;

    close(listen_fd);

    // wake up workers so they can exit when the queue is empty.
    queue_close(&g_queue);

    // wait for every worker thread to finish.
    for (int i = 0; i < g_num_workers; i++) {
        pthread_join(g_workers[i], NULL);
    }

    // stage 4: wait for the sweeper to exit before freeing the table
    if (g_sweeper_started) {
        pthread_join(g_sweeper, NULL);
    }

    free(g_workers);
    g_workers = NULL;

    queue_destroy(&g_queue);
    table_free(&g_table);
    stats_destroy(&g_stats);

    if (g_wal != NULL) {
        fclose(g_wal);
        g_wal = NULL;
    }

    return 0;
}
