#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MAX_EVENTS 256
#define HIST_FINE_US 10000
#define HIST_COARSE_BINS 10000
#define HIST_TOTAL (HIST_FINE_US + HIST_COARSE_BINS + 1)

static uint64_t g_hist[HIST_TOTAL];
static uint64_t g_resp_count = 0;
static uint64_t g_rtt_sum_ns = 0;

static uint8_t *g_tx_buf = NULL;
static uint8_t g_rx_buf[262144];
static size_t g_cframe_len = 0;
static size_t g_sframe_len = 0;
static size_t g_depth = 1;

typedef struct {
    int fd;
    int want_out;
    uint64_t tx_bytes;
    uint64_t rx_frames;
    size_t rx_partial;
    uint64_t *ts_ring;
    size_t ts_head;
    size_t ts_tail;
    size_t ts_mask;
} conn_t;

static inline uint64_t mono_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static size_t next_pow2(size_t x) {
    size_t p = 1;
    while (p < x) p <<= 1;
    return p;
}

static inline void hist_add(uint64_t rtt_ns) {
    uint64_t us = rtt_ns / 1000ULL;
    if (us < HIST_FINE_US) {
        g_hist[us]++;
    } else {
        uint64_t idx = (us - HIST_FINE_US) / 100ULL;
        if (idx < HIST_COARSE_BINS) g_hist[HIST_FINE_US + idx]++;
        else g_hist[HIST_TOTAL - 1]++;
    }
}

static double hist_pct(uint64_t total, unsigned pct) {
    if (total == 0) return 0.0;
    uint64_t target = total / 100 * pct + (total % 100 * pct + 99) / 100;
    if (target == 0) target = 1;
    uint64_t acc = 0;
    for (int i = 0; i < HIST_TOTAL; i++) {
        acc += g_hist[i];
        if (acc >= target) {
            if (i < HIST_FINE_US) return (double)i / 1000.0;
            if (i < HIST_FINE_US + HIST_COARSE_BINS)
                return (double)(HIST_FINE_US + (uint64_t)(i - HIST_FINE_US) * 100ULL + 50ULL) / 1000.0;
            return 1010.0;
        }
    }
    return 1010.0;
}

static void build_tx_buf(size_t payload_size, size_t depth) {
    size_t hdr_c = (payload_size <= 125) ? 6 : 8;
    size_t hdr_s = (payload_size <= 125) ? 2 : 4;
    g_cframe_len = hdr_c + payload_size;
    g_sframe_len = hdr_s + payload_size;
    size_t span = depth * g_cframe_len;

    g_tx_buf = (uint8_t *)malloc(span * 2);
    if (!g_tx_buf) {
        perror("malloc g_tx_buf");
        exit(1);
    }

    uint32_t rng = 0x12345678U;
    for (size_t f = 0; f < depth; f++) {
        uint8_t *p = g_tx_buf + f * g_cframe_len;
        p[0] = 0x82; /* FIN + Binary */
        if (payload_size <= 125) {
            p[1] = (uint8_t)(0x80U | payload_size);
        } else {
            p[1] = (uint8_t)(0x80U | 126U);
            p[2] = (uint8_t)(payload_size >> 8);
            p[3] = (uint8_t)(payload_size & 0xFFU);
        }
        rng ^= rng << 13;
        rng ^= rng >> 17;
        rng ^= rng << 5;
        uint8_t mask[4] = {
            (uint8_t)(rng & 0xFFU),
            (uint8_t)((rng >> 8) & 0xFFU),
            (uint8_t)((rng >> 16) & 0xFFU),
            (uint8_t)((rng >> 24) & 0xFFU),
        };
        memcpy(p + hdr_c - 4, mask, 4);
        for (size_t i = 0; i < payload_size; i++) {
            uint8_t raw = (uint8_t)('A' + ((f + i) % 26));
            p[hdr_c + i] = (uint8_t)(raw ^ mask[i & 3]);
        }
    }
    memcpy(g_tx_buf + span, g_tx_buf, span);
}

static int connect_ws(const char *host, int port, const char *path) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid IPv4 address: %s\n", host);
        close(fd);
        return -1;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("connect");
        close(fd);
        return -1;
    }

    char req[1024];
    int hlen = snprintf(req, sizeof(req),
                        "GET %s HTTP/1.1\r\n"
                        "Host: %s:%d\r\n"
                        "Upgrade: websocket\r\n"
                        "Connection: Upgrade\r\n"
                        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                        "Sec-WebSocket-Version: 13\r\n\r\n",
                        path, host, port);
    if (hlen < 0 || (size_t)hlen >= sizeof(req)) {
        close(fd);
        return -1;
    }
    if (send(fd, req, (size_t)hlen, MSG_NOSIGNAL) != hlen) {
        perror("handshake send");
        close(fd);
        return -1;
    }

    char resp[2048];
    size_t got = 0;
    while (got + 1 < sizeof(resp)) {
        ssize_t n = recv(fd, resp + got, sizeof(resp) - 1 - got, 0);
        if (n <= 0) {
            perror("handshake recv");
            close(fd);
            return -1;
        }
        got += (size_t)n;
        resp[got] = '\0';
        if (strstr(resp, "\r\n\r\n") != NULL) break;
    }
    if (strstr(resp, " 101 ") == NULL) {
        fprintf(stderr, "Handshake rejected: %.120s\n", resp);
        close(fd);
        return -1;
    }

    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0) {
        perror("fcntl O_NONBLOCK");
        close(fd);
        return -1;
    }
    return fd;
}

static void update_epoll(int epfd, conn_t *c, int want_out) {
    if (c->want_out == want_out) return;
    c->want_out = want_out;
    struct epoll_event ev;
    ev.events = EPOLLIN | (want_out ? EPOLLOUT : 0);
    ev.data.ptr = c;
    epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &ev);
}

static int try_send(int epfd, conn_t *c, uint64_t now_ns) {
    size_t max_ahead = g_depth * g_cframe_len;
    while (1) {
        uint64_t acked_bytes = c->rx_frames * g_cframe_len;
        if (c->tx_bytes < acked_bytes) return -1;
        size_t in_flight = (size_t)(c->tx_bytes - acked_bytes);
        if (in_flight >= max_ahead) {
            update_epoll(epfd, c, 0);
            return 0;
        }
        size_t to_send = max_ahead - in_flight;
        size_t off = (size_t)(c->tx_bytes % max_ahead);
        ssize_t n = send(c->fd, g_tx_buf + off, to_send, MSG_NOSIGNAL);
        if (n > 0) {
            uint64_t old_full = c->tx_bytes / g_cframe_len;
            c->tx_bytes += (uint64_t)n;
            uint64_t new_full = c->tx_bytes / g_cframe_len;
            for (uint64_t k = old_full; k < new_full; k++) {
                c->ts_ring[c->ts_head] = now_ns;
                c->ts_head = (c->ts_head + 1) & c->ts_mask;
            }
            if ((size_t)n < to_send) {
                update_epoll(epfd, c, 1);
                return 0;
            }
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            update_epoll(epfd, c, 1);
            return 0;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            return -1;
        }
    }
}

static int try_recv(int epfd, conn_t *c, uint64_t now_ns, int measuring) {
    while (1) {
        ssize_t n = recv(c->fd, g_rx_buf, sizeof(g_rx_buf), 0);
        if (n > 0) {
            size_t rem = (size_t)n;
            size_t pos = 0;
            while (rem > 0) {
                size_t need = g_sframe_len - c->rx_partial;
                if (c->rx_partial == 0 && __builtin_expect(g_rx_buf[pos] != 0x82, 0)) {
                    fprintf(stderr, "Unexpected frame byte 0x%02x (expected 0x82)\n",
                            g_rx_buf[pos]);
                    return -1;
                }
                if (rem >= need) {
                    pos += need;
                    rem -= need;
                    c->rx_partial = 0;
                    c->rx_frames++;
                    if (c->ts_tail != c->ts_head) {
                        uint64_t sent_ns = c->ts_ring[c->ts_tail];
                        c->ts_tail = (c->ts_tail + 1) & c->ts_mask;
                        if (measuring) {
                            uint64_t rtt_ns = (now_ns > sent_ns) ? (now_ns - sent_ns) : 0;
                            hist_add(rtt_ns);
                            g_rtt_sum_ns += rtt_ns;
                            g_resp_count++;
                        }
                    }
                } else {
                    c->rx_partial += rem;
                    pos += rem;
                    rem = 0;
                }
            }
        } else if (n == 0) {
            return -1;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        } else if (errno == EINTR) {
            continue;
        } else {
            return -1;
        }
    }
    return try_send(epfd, c, now_ns);
}

int main(int argc, char **argv) {
    if (argc < 9) {
        fprintf(stderr,
                "Usage: %s <host> <port> <path> <pingpong|pipeline> <conns> "
                "<payload_size> <warmup_s> <measure_s> [depth]\n",
                argv[0]);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);

    const char *host = argv[1];
    int port = atoi(argv[2]);
    const char *path = argv[3];
    const char *mode = argv[4];
    int is_pipeline = (strcmp(mode, "pipeline") == 0);
    if (!is_pipeline && strcmp(mode, "pingpong") != 0) {
        fprintf(stderr, "Mode must be pingpong or pipeline\n");
        return 1;
    }

    size_t conns_n = strtoul(argv[5], NULL, 10);
    size_t payload_size = strtoul(argv[6], NULL, 10);
    double warmup_s = strtod(argv[7], NULL);
    double measure_s = strtod(argv[8], NULL);
    g_depth = (argc >= 10) ? strtoul(argv[9], NULL, 10) : (is_pipeline ? 512 : 1);

    if (conns_n == 0 || g_depth == 0 || payload_size == 0 || payload_size > 65535) {
        fprintf(stderr, "Invalid conns/depth/payload_size (1..65535)\n");
        return 1;
    }

    build_tx_buf(payload_size, g_depth);
    size_t ts_cap = next_pow2(g_depth + 1);

    int epfd = epoll_create1(0);
    if (epfd < 0) {
        perror("epoll_create1");
        return 1;
    }

    conn_t *conns = (conn_t *)calloc(conns_n, sizeof(conn_t));
    if (!conns) {
        perror("calloc conns");
        return 1;
    }

    uint64_t t0 = mono_ns();
    for (size_t i = 0; i < conns_n; i++) {
        conns[i].fd = connect_ws(host, port, path);
        if (conns[i].fd < 0) {
            fprintf(stderr, "Failed at connection %zu/%zu (check ulimit -n)\n", i, conns_n);
            return 1;
        }
        conns[i].ts_ring = (uint64_t *)calloc(ts_cap, sizeof(uint64_t));
        if (!conns[i].ts_ring) {
            perror("calloc timestamp ring");
            return 1;
        }
        conns[i].ts_mask = ts_cap - 1;
        conns[i].want_out = 1;

        struct epoll_event ev;
        ev.events = EPOLLIN | EPOLLOUT;
        ev.data.ptr = &conns[i];
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, conns[i].fd, &ev) != 0) {
            perror("epoll_ctl ADD");
            return 1;
        }
        if (try_send(epfd, &conns[i], t0) != 0) {
            fprintf(stderr, "Initial send failed on conn %zu\n", i);
            return 1;
        }
    }

    uint64_t start_ns = mono_ns();
    if (getenv("BENCH_SYNC")) {
        /* Start every generator's warmup from one monotonic deadline. */
        uint64_t target;
        if (printf("READY\n") < 0 || fflush(stdout) != 0 ||
            fread(&target, sizeof target, 1, stdin) != 1) {
            fprintf(stderr, "Benchmark synchronization failed\n");
            return 1;
        }
        if (target <= mono_ns()) {
            fprintf(stderr, "Benchmark synchronization deadline expired\n");
            return 1;
        }
        struct timespec deadline = {
            (time_t)(target / 1000000000ULL),
            (long)(target % 1000000000ULL)
        };
        int rc;
        do {
            rc = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &deadline, NULL);
        } while (rc == EINTR);
        if (rc != 0) {
            fprintf(stderr, "Benchmark synchronization sleep failed\n");
            return 1;
        }
        start_ns = target;
    }
    uint64_t measure_start_ns = start_ns + (uint64_t)(warmup_s * 1e9);
    uint64_t measure_end_ns = measure_start_ns + (uint64_t)(measure_s * 1e9);
    uint64_t real_start_ns = 0;
    struct rusage ru_start = {0}, ru_end = {0};
    int measuring = 0;
    size_t errors = 0;

    struct epoll_event events[MAX_EVENTS];
    while (1) {
        int nfds = epoll_wait(epfd, events, MAX_EVENTS, 50);
        if (nfds < 0 && errno != EINTR) {
            perror("epoll_wait");
            errors++;
            break;
        }
        uint64_t now_ns = mono_ns();
        if (!measuring && now_ns >= measure_start_ns) {
            measuring = 1;
            real_start_ns = now_ns;
            getrusage(RUSAGE_SELF, &ru_start);
        }
        if (measuring && now_ns >= measure_end_ns) {
            getrusage(RUSAGE_SELF, &ru_end);
            break;
        }

        for (int i = 0; i < nfds; i++) {
            conn_t *c = (conn_t *)events[i].data.ptr;
            uint32_t e = events[i].events;
            uint64_t ev_ns = mono_ns();
            int rc = 0;
            if (e & (EPOLLERR | EPOLLHUP)) {
                rc = -1;
            } else {
                if (e & EPOLLIN) rc = try_recv(epfd, c, ev_ns, measuring);
                if (rc == 0 && (e & EPOLLOUT)) rc = try_send(epfd, c, ev_ns);
            }
            if (rc != 0) {
                errors++;
                epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
                close(c->fd);
                c->fd = -1;
            }
        }
    }

    uint64_t end_ns = mono_ns();
    double elapsed_s = (real_start_ns > 0) ? (double)(end_ns - real_start_ns) / 1e9 : 0.0;
    double rps = (elapsed_s > 0.0) ? ((double)g_resp_count / elapsed_s) : 0.0;
    double mean_ms = (g_resp_count > 0) ? ((double)g_rtt_sum_ns / (double)g_resp_count / 1e6) : 0.0;
    double p99_ms = hist_pct(g_resp_count, 99);

    double gen_cpu_s =
    (double)(ru_end.ru_utime.tv_sec - ru_start.ru_utime.tv_sec) +
    (double)(ru_end.ru_utime.tv_usec - ru_start.ru_utime.tv_usec) / 1e6 +
    (double)(ru_end.ru_stime.tv_sec - ru_start.ru_stime.tv_sec) +
    (double)(ru_end.ru_stime.tv_usec - ru_start.ru_stime.tv_usec) / 1e6;
    double gen_cpu_pct = (elapsed_s > 0.0) ? (gen_cpu_s / elapsed_s * 100.0) : 0.0;

    printf("%s-%zu (depth=%zu): %.0f responses/s; mean=%.3f ms; p99=%.3f ms; gen_cpu=%.1f%%; errors=%zu\n",
           mode, conns_n, g_depth, rps, mean_ms, p99_ms, gen_cpu_pct, errors);

    const char *result_path = getenv("BENCH_RESULT");
    if (result_path) {
        /* Export exact counters outside the measured loop for pooled statistics. */
        FILE *result = fopen(result_path, "w");
        if (!result) {
            perror("open benchmark result");
            return 1;
        }
        fprintf(result,
                "{\"schema\":1,\"connections\":%zu,\"depth\":%zu,"
                "\"payload_bytes\":%zu,\"responses\":%llu,\"rtt_sum_ns\":%llu,"
                "\"measure_start_ns\":%llu,\"real_start_ns\":%llu,\"end_ns\":%llu,"
                "\"cpu_seconds\":%.9f,\"errors\":%zu,\"histogram\":[",
                conns_n, g_depth, payload_size,
                (unsigned long long)g_resp_count, (unsigned long long)g_rtt_sum_ns,
                (unsigned long long)measure_start_ns, (unsigned long long)real_start_ns,
                (unsigned long long)end_ns, gen_cpu_s, errors);
        for (size_t i = 0; i < HIST_TOTAL; i++) {
            fprintf(result, "%s%llu", i ? "," : "", (unsigned long long)g_hist[i]);
        }
        fputs("]}\n", result);
        int failed = ferror(result);
        if (fclose(result) != 0 || failed) {
            fprintf(stderr, "Writing benchmark result failed\n");
            return 1;
        }
    }

    for (size_t i = 0; i < conns_n; i++) {
        if (conns[i].fd >= 0) close(conns[i].fd);
        free(conns[i].ts_ring);
    }
    free(conns);
    free(g_tx_buf);
    close(epfd);
    return (errors == 0 && g_resp_count > 0) ? 0 : 1;
}
