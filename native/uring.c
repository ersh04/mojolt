#define _GNU_SOURCE
#include "uring.h"
#include <errno.h>
#include <limits.h>
#include <linux/io_uring.h>
#include <poll.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>

#define RING_EVENT (UINT64_MAX - 1)
#define SLOT_BITS 15
#define SLOT_MASK ((UINT64_C(1) << SLOT_BITS) - 1)
_Static_assert(POLLIN == EPOLLIN && POLLOUT == EPOLLOUT && POLLRDHUP == EPOLLRDHUP, "Linux poll masks must match epoll");
struct watch {
    uint64_t id, token;
    int fd;
    uint32_t mask;
    int active, armed, queued;
    unsigned next;
};
struct ring {
    int fd, event, epoll_fd;
    void *sq, *cq;
    size_t sq_size, cq_size, sqes_size;
    struct io_uring_sqe *sqes;
    unsigned *sq_head, *sq_tail, *sq_mask, *sq_array;
    unsigned *cq_head, *cq_tail, *cq_mask, *sq_flags;
    struct io_uring_cqe *cqes;
    struct watch *watches;
    unsigned capacity, free_head, pending_count;
    unsigned *buckets, *pending;
    uint64_t sequence;
};

/* Memory barriers synchronize ring access with the kernel. */
static unsigned acquire(unsigned *pointer) { return __atomic_load_n(pointer, __ATOMIC_ACQUIRE); }
static void release(unsigned *pointer, unsigned value) { __atomic_store_n(pointer, value, __ATOMIC_RELEASE); }
static int enter(struct ring *ring, unsigned count, unsigned flags) {
    int result;
    do { result = (int)syscall(__NR_io_uring_enter, ring->fd, count, 0, flags, NULL, 0); }
    while (result < 0 && errno == EINTR);
    return result;
}
static int flush(struct ring *ring) {
    unsigned pending;
    while ((pending = acquire(ring->sq_tail) - acquire(ring->sq_head)) != 0) {
        int result = enter(ring, pending, 0);
        if (result < 0) return -1;
        if (result == 0) { errno = EIO; return -1; }
    }
    return 0;
}
static int queue(struct ring *ring, struct io_uring_sqe request) {
    unsigned tail = acquire(ring->sq_tail);
    if (tail - acquire(ring->sq_head) > *ring->sq_mask && flush(ring)) return -1;
    unsigned index = tail & *ring->sq_mask;
    ring->sqes[index] = request;
    ring->sq_array[index] = index;
    release(ring->sq_tail, tail + 1);
    return 0;
}
static int submit(struct ring *ring, struct io_uring_sqe request) {
    return queue(ring, request) ? -1 : flush(ring);
}
static int cancel(struct ring *ring, struct watch *watch) {
    if (!watch->armed) return 0;
    struct io_uring_sqe request = {0};
    request.opcode = IORING_OP_POLL_REMOVE;
    request.addr = watch->token;
    /* A zero token marks cancellation completions. */
    request.user_data = 0;
    if (submit(ring, request)) return -1;
    watch->armed = 0;
    watch->token = 0;
    return 0;
}
static int arm(struct ring *ring, unsigned index) {
    struct watch *watch = &ring->watches[index];
    if (ring->sequence == (UINT64_MAX >> SLOT_BITS)) { errno = EOVERFLOW; return -1; }
    uint64_t token = (++ring->sequence << SLOT_BITS) | index;
    struct io_uring_sqe request = {0};
    request.opcode = IORING_OP_POLL_ADD;
    request.fd = watch->fd;
    request.poll_events = (uint16_t)(watch->mask | ((watch->mask & POLLIN) ? POLLRDHUP : 0));
    request.user_data = token;
    if (queue(ring, request)) return -1;
    watch->token = token;
    watch->armed = 1;
    return 0;
}
void ws_uring_free(void *raw) {
    struct ring *ring = raw;
    if (!ring) return;
    int saved = errno;
    if (ring->event >= 0) {
        (void)epoll_ctl(ring->epoll_fd, EPOLL_CTL_DEL, ring->event, NULL);
        if (ring->fd >= 0) (void)syscall(__NR_io_uring_register, ring->fd, IORING_UNREGISTER_EVENTFD, NULL, 0);
    }
    /* Closing the ring cancels pending requests without borrowing application buffers. */
    if (ring->sqes && ring->sqes != MAP_FAILED) munmap(ring->sqes, ring->sqes_size);
    if (ring->cq && ring->cq != ring->sq && ring->cq != MAP_FAILED) munmap(ring->cq, ring->cq_size);
    if (ring->sq && ring->sq != MAP_FAILED) munmap(ring->sq, ring->sq_size);
    if (ring->fd >= 0) close(ring->fd);
    if (ring->event >= 0) close(ring->event);
    free(ring->pending);
    free(ring->buckets);
    free(ring->watches);
    free(ring);
    errno = saved;
}
void *ws_uring_new(int epoll_fd, unsigned entries, unsigned capacity) {
    if (entries < 2 || entries > 32768 || capacity < 1 || capacity > 32768) { errno = EINVAL; return NULL; }
    struct ring *ring = calloc(1, sizeof *ring);
    if (!ring) return NULL;
    ring->fd = ring->event = -1;
    ring->epoll_fd = epoll_fd;
    ring->capacity = capacity;
    ring->watches = calloc(capacity, sizeof *ring->watches);
    ring->buckets = calloc(capacity, sizeof *ring->buckets);
    ring->pending = calloc(capacity, sizeof *ring->pending);
    if (!ring->watches || !ring->pending || !ring->buckets) goto failure;
    ring->free_head = 1;
    for (unsigned i = 1; i < capacity; ++i) ring->watches[i-1].next = i + 1;
    struct io_uring_params params = {0};
    params.flags = IORING_SETUP_CQSIZE;
    params.cq_entries = capacity * 4 > entries * 2 ? capacity * 4 : entries * 2;
    if (params.cq_entries > 65536) params.cq_entries = 65536;
    ring->fd = (int)syscall(__NR_io_uring_setup, entries, &params);
    if (ring->fd < 0) goto failure;
    /* Require reliable delivery of completions to track request ownership. */
    if (!(params.features & IORING_FEAT_NODROP)) { errno = EOPNOTSUPP; goto failure; }
    ring->sq_size = params.sq_off.array + params.sq_entries * sizeof(unsigned);
    ring->cq_size = params.cq_off.cqes + params.cq_entries * sizeof(struct io_uring_cqe);
    if (params.features & IORING_FEAT_SINGLE_MMAP) {
        if (ring->cq_size > ring->sq_size) ring->sq_size = ring->cq_size;
        ring->sq = mmap(NULL, ring->sq_size, PROT_READ | PROT_WRITE, MAP_SHARED, ring->fd, IORING_OFF_SQ_RING);
        ring->cq = ring->sq;
    } else {
        ring->sq = mmap(NULL, ring->sq_size, PROT_READ | PROT_WRITE, MAP_SHARED, ring->fd, IORING_OFF_SQ_RING);
        ring->cq = mmap(NULL, ring->cq_size, PROT_READ | PROT_WRITE, MAP_SHARED, ring->fd, IORING_OFF_CQ_RING);
    }
    if (ring->sq == MAP_FAILED || ring->cq == MAP_FAILED) goto failure;
    ring->sqes_size = params.sq_entries * sizeof(struct io_uring_sqe);
    ring->sqes = mmap(NULL, ring->sqes_size, PROT_READ | PROT_WRITE, MAP_SHARED, ring->fd, IORING_OFF_SQES);
    if (ring->sqes == MAP_FAILED) goto failure;
#define SQ_FIELD(name, offset) ring->name = (void *)((char *)ring->sq + params.sq_off.offset)
#define CQ_FIELD(name, offset) ring->name = (void *)((char *)ring->cq + params.cq_off.offset)
    SQ_FIELD(sq_head, head); SQ_FIELD(sq_tail, tail); SQ_FIELD(sq_mask, ring_mask);
    SQ_FIELD(sq_array, array); SQ_FIELD(sq_flags, flags);
    CQ_FIELD(cq_head, head); CQ_FIELD(cq_tail, tail); CQ_FIELD(cq_mask, ring_mask); CQ_FIELD(cqes, cqes);
#undef SQ_FIELD
#undef CQ_FIELD
    ring->event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (ring->event < 0) goto failure;
    /* Register the event descriptor directly without liburing. */
    if (syscall(__NR_io_uring_register, ring->fd, IORING_REGISTER_EVENTFD, &ring->event, 1) < 0) goto failure;
    struct epoll_event event = {.events = EPOLLIN, .data.u64 = RING_EVENT};
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, ring->event, &event)) goto failure;
    return ring;
failure:
    ws_uring_free(ring);
    return NULL;
}
/* Links use slot + 1 so zero terminates both hash chains and the free list. */
static unsigned *lookup(struct ring *ring, uint64_t id) {
    unsigned *link = &ring->buckets[id % ring->capacity];
    while (*link && ring->watches[*link - 1].id != id)
        link = &ring->watches[*link - 1].next;
    return link;
}
static void schedule(struct ring *ring, unsigned slot) {
    if (ring->watches[slot].queued) return;
    ring->watches[slot].queued = 1;
    ring->pending[ring->pending_count++] = slot;
}
int ws_uring_forget(void *raw, uint64_t id) {
    struct ring *ring = raw;
    unsigned *link = lookup(ring, id);
    if (!*link) return 0;
    unsigned index = *link;
    struct watch *watch = &ring->watches[index - 1];
    if (cancel(ring, watch)) return -1;
    *link = watch->next;
    watch->active = 0;
    watch->next = ring->free_head;
    ring->free_head = index;
    return 0;
}
int ws_uring_watch(void *raw, int operation, int fd, uint64_t id, uint32_t mask) {
    struct ring *ring = raw;
    if (operation == EPOLL_CTL_DEL) return ws_uring_forget(ring, id);
    if (id == 0 || id >= RING_EVENT || fd < 0 || !mask || (mask & ~(uint32_t)(EPOLLIN | EPOLLOUT))) { errno = EINVAL; return -1; }
    unsigned *link = lookup(ring, id);
    struct watch *watch = *link ? &ring->watches[*link - 1] : NULL;
    if (operation == EPOLL_CTL_ADD) {
        if (watch) { errno = EEXIST; return -1; }
        if (!ring->free_head) { errno = ENOSPC; return -1; }
        *link = ring->free_head;
        watch = &ring->watches[*link - 1];
        ring->free_head = watch->next;
        /* Reuse a pending slot without appending a second rearm request. */
        *watch = (struct watch){.id = id, .fd = fd, .mask = mask, .active = 1, .queued = watch->queued};
        schedule(ring, *link - 1);
        return 0;
    }
    if (operation != EPOLL_CTL_MOD) { errno = EINVAL; return -1; }
    if (!watch) { errno = ENOENT; return -1; }
    if (watch->mask != mask || watch->fd != fd) {
        if (cancel(ring, watch)) return -1;
        watch->fd = fd;
        watch->mask = mask;
        schedule(ring, *link - 1);
    }
    return 0;
}
static int drain_event(struct ring *ring) {
    uint64_t count;
    for (;;) {
        ssize_t result = read(ring->event, &count, sizeof count);
        if (result == sizeof count) continue;
        if (result < 0 && errno == EINTR) continue;
        if (result < 0 && errno == EAGAIN) return 0;
        if (result >= 0) errno = EIO;
        return -1;
    }
}
static int reap(struct ring *ring, uint64_t *ids, uint32_t *flags, int capacity) {
    int count = 0;
    unsigned head = acquire(ring->cq_head), tail = acquire(ring->cq_tail);
    while (head != tail && count < capacity) {
        struct io_uring_cqe event = ring->cqes[head & *ring->cq_mask];
        ++head;
        if (!event.user_data) {
            if (event.res < 0 && event.res != -ENOENT && event.res != -EALREADY) {
                release(ring->cq_head, head);
                errno = -event.res;
                return -1;
            }
            continue;
        }
        unsigned slot = (unsigned)(event.user_data & SLOT_MASK);
        if (slot >= ring->capacity) continue;
        struct watch *watch = &ring->watches[slot];
        /* A generation token rejects stale completions after descriptor reuse. */
        if (!watch->active || watch->token != event.user_data) continue;
        watch->armed = 0;
        watch->token = 0;
        schedule(ring, slot);
        if (event.res == -ECANCELED) continue;
        ids[count] = watch->id;
        flags[count] = event.res >= 0 ? (uint32_t)event.res : EPOLLERR;
        if (flags[count] & POLLNVAL) flags[count] |= EPOLLERR;
        ++count;
    }
    release(ring->cq_head, head);
    return count;
}
static int epoll_ready(struct ring *ring, uint64_t *ids, uint32_t *flags, int capacity, int timeout_ms) {
    struct epoll_event events[128];
    int ready = epoll_wait(ring->epoll_fd, events, capacity, timeout_ms);
    if (ready < 0) return errno == EINTR ? 0 : -1;
    int count = 0;
    for (int i = 0; i < ready; ++i) {
        if (events[i].data.u64 == RING_EVENT) {
            if (events[i].events & (EPOLLERR | EPOLLHUP)) { errno = EIO; return -1; }
            if (drain_event(ring)) return -1;
        } else {
            ids[count] = events[i].data.u64;
            flags[count++] = events[i].events;
        }
    }
    return count;
}
int ws_uring_wait(void *raw, uint64_t *ids, uint32_t *flags, int capacity, int timeout_ms) {
    struct ring *ring = raw;
    if (capacity < 1 || capacity > 128 || timeout_ms < -1) { errno = EINVAL; return -1; }
    while (ring->pending_count) {
        unsigned slot = ring->pending[--ring->pending_count];
        struct watch *watch = &ring->watches[slot];
        watch->queued = 0;
        if (watch->active && !watch->armed && arm(ring, slot)) return -1;
    }
    if (flush(ring)) return -1;
    if (drain_event(ring)) return -1;
    /* Service control events even when the completion queue stays full. */
    int count = epoll_ready(ring, ids, flags, capacity, 0);
    if (count < 0 || count == capacity) return count;
    int extra = reap(ring, ids + count, flags + count, capacity - count);
    if (extra < 0) return -1;
    count += extra;
    if (count == capacity) return count;
    if (acquire(ring->sq_flags) & IORING_SQ_CQ_OVERFLOW) {
        if (enter(ring, 0, IORING_ENTER_GETEVENTS) < 0) return -1;
        extra = reap(ring, ids + count, flags + count, capacity - count);
        if (extra < 0) return -1;
        count += extra;
    }
    if (count) return count;
    count = epoll_ready(ring, ids, flags, capacity, timeout_ms);
    if (count < 0 || count == capacity) return count;
    /* A single notification can cover multiple batches of completions. */
    extra = reap(ring, ids + count, flags + count, capacity - count);
    return extra < 0 ? -1 : count + extra;
}
int ws_uring_fallback_error(int error) {
    return error == ENOSYS || error == EPERM || error == EACCES || error == EOPNOTSUPP || error == EINVAL;
}
int ws_uring_probe(void) {
    int epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd < 0) return errno;
    void *ring = ws_uring_new(epoll_fd, 2, 1);
    int result = ring ? 0 : errno;
    ws_uring_free(ring);
    close(epoll_fd);
    return result;
}
