/*
 * bench_client.c -- Mini-KV concurrent benchmark client
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * YOU write this file. The scaffolding here is intentionally minimal:
 * an argument parser and nothing else. Your job is to fill in the rest.
 *
 * Usage:
 *   ./bench_client <host> <port> <num_clients> <ops_per_client> <read_pct>
 *
 * Requirements (from the spec):
 *   - Spawn <num_clients> threads.
 *   - Each thread opens its own TCP connection to <host>:<port>.
 *   - Each thread issues <ops_per_client> operations.
 *   - <read_pct> percent of ops are GETs; the rest are PUTs.
 *   - Keys drawn from a small pool (~1000 keys) so GETs actually hit.
 *   - Report total wall-clock time and overall throughput (ops/sec).
 *
 * Hints:
 *   - Use clock_gettime(CLOCK_MONOTONIC, ...) to measure elapsed time.
 *   - Each thread needs its own rand_r() seed to avoid serialization on
 *     the global rand() lock.
 *   - Read the server's reply line-by-line; don't assume one TCP packet
 *     per command.
 */

#define _POSIX_C_SOURCE 200809L

/*
 * bench_client.c -- Mini-KV concurrent benchmark client
 *
 * Usage:
 *   ./bench_client <host> <port> <num_clients> <ops_per_client> <read_pct>
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define KEY_POOL_SIZE 1000
#define MAX_CMD_LEN   512
#define MAX_REPLY_LEN 512

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

typedef struct client_args {
    const char *host;
    const char *port_str;
    int client_id;
    int ops_per_client;
    int read_pct;
    unsigned long ops_done;
    unsigned long errors;
} client_args_t;

static void usage(const char *prog) {
    fprintf(stderr,
            "usage: %s <host> <port> <num_clients> <ops_per_client> <read_pct>\n",
            prog);
}

static double elapsed_seconds(struct timespec start, struct timespec end) {
    double sec = (double)(end.tv_sec - start.tv_sec);
    double nsec = (double)(end.tv_nsec - start.tv_nsec) / 1000000000.0;

    return sec + nsec;
}

static int connect_to_server(const char *host, const char *port_str) {
    struct addrinfo hints;
    struct addrinfo *result = NULL;
    struct addrinfo *rp;
    int fd = -1;
    int rc;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    rc = getaddrinfo(host, port_str, &hints, &result);

    if (rc != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(rc));
        return -1;
    }

    for (rp = result; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);

        if (fd < 0) {
            continue;
        }

        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) {
            break;
        }

        close(fd);
        fd = -1;
    }

    freeaddrinfo(result);

    return fd;
}

static int send_all(int fd, const char *msg) {
    size_t total = 0;
    size_t len = strlen(msg);

    while (total < len) {
        ssize_t n = send(fd, msg + total, len - total, MSG_NOSIGNAL);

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

static ssize_t recv_line(int fd, char *buf, size_t cap) {
    size_t len = 0;

    if (cap == 0) {
        return -1;
    }

    while (1) {
        char c;
        ssize_t n = recv(fd, &c, 1, 0);

        if (n == 0) {
            if (len == 0) {
                return 0;
            }

            break;
        }

        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        if (c == '\n') {
            break;
        }

        if (len + 1 >= cap) {
            buf[0] = '\0';
            return -1;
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

static int send_command_read_reply(int fd, const char *cmd, char *reply, size_t reply_cap) {
    if (send_all(fd, cmd) < 0) {
        return -1;
    }

    if (recv_line(fd, reply, reply_cap) <= 0) {
        return -1;
    }

    return 0;
}

static int warmup_keys(const char *host, const char *port_str) {
    int fd = connect_to_server(host, port_str);
    char cmd[MAX_CMD_LEN];
    char reply[MAX_REPLY_LEN];

    if (fd < 0) {
        return -1;
    }

    /*
     * Fill the server with 1000 keys before timing.
     * This makes GET requests more likely to return VALUE instead of NOT_FOUND.
     */
    for (int i = 0; i < KEY_POOL_SIZE; i++) {
        snprintf(cmd, sizeof(cmd), "PUT bench%d warm%d\n", i, i);

        if (send_command_read_reply(fd, cmd, reply, sizeof(reply)) < 0) {
            close(fd);
            return -1;
        }

        if (strcmp(reply, "OK") != 0) {
            fprintf(stderr, "warmup failed: expected OK, got '%s'\n", reply);
            close(fd);
            return -1;
        }
    }

    (void)send_all(fd, "QUIT\n");
    (void)recv_line(fd, reply, sizeof(reply));

    close(fd);

    return 0;
}

static void *client_thread_main(void *arg) {
    client_args_t *args = (client_args_t *)arg;
    unsigned int seed = (unsigned int)time(NULL) ^
                        (unsigned int)(args->client_id * 2654435761u);

    char cmd[MAX_CMD_LEN];
    char reply[MAX_REPLY_LEN];
    int fd = connect_to_server(args->host, args->port_str);

    if (fd < 0) {
        args->errors = (unsigned long)args->ops_per_client;
        return NULL;
    }

    for (int i = 0; i < args->ops_per_client; i++) {
        int key_id = (int)(rand_r(&seed) % KEY_POOL_SIZE);
        int choice = (int)(rand_r(&seed) % 100);
        int is_read = choice < args->read_pct;

        if (is_read) {
            snprintf(cmd, sizeof(cmd), "GET bench%d\n", key_id);
        } else {
            snprintf(cmd, sizeof(cmd), "PUT bench%d c%d_%d\n",
                     key_id, args->client_id, i);
        }

        if (send_command_read_reply(fd, cmd, reply, sizeof(reply)) < 0) {
            args->errors++;
            break;
        }

        if (is_read) {
            if (strncmp(reply, "VALUE ", 6) != 0 &&
                strcmp(reply, "NOT_FOUND") != 0) {
                args->errors++;
            }
        } else {
            if (strcmp(reply, "OK") != 0) {
                args->errors++;
            }
        }

        args->ops_done++;
    }

    (void)send_all(fd, "QUIT\n");
    (void)recv_line(fd, reply, sizeof(reply));

    close(fd);

    return NULL;
}

int main(int argc, char **argv) {
    const char *host;
    int port;
    int num_clients;
    int ops_per_client;
    int read_pct;

    char port_str[16];

    pthread_t *threads;
    client_args_t *args;

    struct timespec start;
    struct timespec end;

    unsigned long total_ops = 0;
    unsigned long total_errors = 0;
    double seconds;

    if (argc != 6) {
        usage(argv[0]);
        return 1;
    }

    host = argv[1];
    port = atoi(argv[2]);
    num_clients = atoi(argv[3]);
    ops_per_client = atoi(argv[4]);
    read_pct = atoi(argv[5]);

    if (port <= 0 || port > 65535 || num_clients < 1 ||
        ops_per_client < 1 || read_pct < 0 || read_pct > 100) {
        usage(argv[0]);
        return 1;
    }

    snprintf(port_str, sizeof(port_str), "%d", port);

    /*
     * Warm up the key space before measuring.
     */
    if (warmup_keys(host, port_str) < 0) {
        fprintf(stderr, "bench_client: warmup failed. Is kvserver running?\n");
        return 1;
    }

    threads = calloc((size_t)num_clients, sizeof(pthread_t));
    args = calloc((size_t)num_clients, sizeof(client_args_t));

    if (threads == NULL || args == NULL) {
        fprintf(stderr, "bench_client: out of memory\n");
        free(threads);
        free(args);
        return 1;
    }

    if (clock_gettime(CLOCK_MONOTONIC, &start) != 0) {
        perror("clock_gettime");
        free(threads);
        free(args);
        return 1;
    }

    for (int i = 0; i < num_clients; i++) {
        args[i].host = host;
        args[i].port_str = port_str;
        args[i].client_id = i;
        args[i].ops_per_client = ops_per_client;
        args[i].read_pct = read_pct;
        args[i].ops_done = 0;
        args[i].errors = 0;

        if (pthread_create(&threads[i], NULL, client_thread_main, &args[i]) != 0) {
            fprintf(stderr, "bench_client: failed to create client thread %d\n", i);
            num_clients = i;
            break;
        }
    }

    for (int i = 0; i < num_clients; i++) {
        pthread_join(threads[i], NULL);
        total_ops += args[i].ops_done;
        total_errors += args[i].errors;
    }

    if (clock_gettime(CLOCK_MONOTONIC, &end) != 0) {
        perror("clock_gettime");
        free(threads);
        free(args);
        return 1;
    }

    seconds = elapsed_seconds(start, end);

    printf("clients=%d ops_per_client=%d read_pct=%d\n",
           num_clients, ops_per_client, read_pct);
    printf("total_ops=%lu errors=%lu\n", total_ops, total_errors);
    printf("elapsed_s=%.6f\n", seconds);

    if (seconds > 0.0) {
        printf("throughput_ops_per_s=%.2f\n", (double)total_ops / seconds);
    } else {
        printf("throughput_ops_per_s=0.00\n");
    }

    free(threads);
    free(args);

    return total_errors == 0 ? 0 : 1;
}