#ifndef MOJOLT_URING_H
#define MOJOLT_URING_H
#include <stdint.h>

/* Кольцо принадлежит одному реактору; сокеты и epoll остаются у вызывающего кода. */
void *ws_uring_new(int epoll_fd, unsigned entries, unsigned capacity);
void ws_uring_free(void *ring);
int ws_uring_watch(void *ring, int operation, int fd, uint64_t id, uint32_t mask);
int ws_uring_forget(void *ring, uint64_t id);
int ws_uring_wait(void *ring, uint64_t *ids, uint32_t *flags, int capacity, int timeout_ms);
int ws_uring_probe(void);
int ws_uring_fallback_error(int error);
#endif
