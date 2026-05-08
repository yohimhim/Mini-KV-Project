/*
 * kv.h -- Mini-KV server: shared declarations
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * You may modify this file. It is provided as a starting point, not a rigid
 * interface. If your design benefits from additional fields or types, add them.
 */
#ifndef KV_H
#define KV_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include <pthread.h>

/* -------- Protocol constants (do NOT change) ---------------------------- */

#define MAX_KEY_LEN    256
#define MAX_VAL_LEN    256
#define MAX_LINE_LEN   (MAX_KEY_LEN + MAX_VAL_LEN + 64)  /* + command + ttl */

/* Response strings. Each response is one line ending in '\n'. */
#define RESP_OK        "OK\n"
#define RESP_BYE       "BYE\n"
#define RESP_NOTFOUND  "NOT_FOUND\n"

/* -------- Your types go here -------------------------------------------- */


//TODO (Stage 1): Define your hash-table entry and bucket types.

//this is one key-value pair
// ex. 'PUT color red', key = "color"; value = "red" next = maybe another entry in the same bucket
typedef struct kv_entry {
    char key[MAX_KEY_LEN + 1];
    char value[MAX_VAL_LEN + 1];

    /*
     * Not used in Stage 1 yet.
     * We add these now because Stage 4 will need TTL support.
     */
    time_t expires_at;
    int has_ttl;

    struct kv_entry *next; //this allows chaining
} kv_entry_t;

typedef struct kv_table {
    kv_entry_t **buckets; // array of linked lists
    size_t num_buckets;   // bucket count from cmd line
    size_t num_keys;      // how many keys are currently stored

    // stage 3: one reader-writer lock protects the whole hash table
    // GET uses read lock
    // PUT & DEL use write lock
    pthread_rwlock_t lock;
} kv_table_t;

typedef struct kv_stats {
    unsigned long hits;
    unsigned long misses;
    unsigned long puts;
    unsigned long dels;
    unsigned long active_conns;
    time_t start_time;
    pthread_mutex_t mutex;
} kv_stats_t;

//TODO (Stage 2): Define your work-queue type (bounded FIFO of int fds).

typedef struct work_queue {
    int *fds;                  /* array storing client socket fds */
    int capacity;              /* max number of fds queue can hold */
    int count;                 /* current number of fds in queue */
    int head;                  /* index where workers remove */
    int tail;                  /* index where main thread inserts */
    int closed;                /* set to 1 during shutdown */

    pthread_mutex_t mutex;     /* protects all queue fields */
    pthread_cond_t not_empty;  /* workers wait on this when queue is empty */
    pthread_cond_t not_full;   /* main waits on this when queue is full */
} work_queue_t;

//TODO (Stage 3): Add an rwlock to your table type.


//TODO (Stage 4): Add expiration timestamp to entries; declare the sweeper
//                thread function.



/* -------- Function prototypes you will likely want ---------------------- */

/* Protocol / connection handling (Stage 1) */
void handle_client(int conn_fd);        /* loop: read line, parse, reply */

/* Hash-table operations (Stage 1, made thread-safe in Stage 3) */
/*   Return 0 on success, -1 on not-found / error. */
/*   You design the full signatures -- these are just suggestions. */
/* int  kv_get(const char *key, char *out_val, size_t out_cap); */
/* int  kv_put(const char *key, const char *val, int ttl_seconds); */
/* int  kv_del(const char *key); */

#endif /* KV_H */
