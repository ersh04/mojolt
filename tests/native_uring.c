#define _GNU_SOURCE
#include "uring.h"
#include <assert.h>
#include <dirent.h>
#include <errno.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <pthread.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

static unsigned descriptor_count(void) {
    DIR *directory = opendir("/proc/self/fd");
    assert(directory);
    unsigned count = 0;
    while (readdir(directory)) ++count;
    closedir(directory);
    return count;
}
static void deny_setup(void) {
    struct sock_filter code[] = {
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_io_uring_setup, 0, 1),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | EPERM),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW)
    };
    struct sock_fprog program = {.len = sizeof code / sizeof code[0], .filter = code};
    assert(prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0);
    assert(prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &program) == 0);
}
struct writer_context { int fd, interrupt; pthread_t waiter; };
static volatile sig_atomic_t interruptions;
static void record_interrupt(int signal_number) {
    (void)signal_number;
    ++interruptions;
}
static void *send_later(void *raw) {
    struct writer_context *context = raw;
    struct timespec delay = {.tv_nsec = 20000000};
    nanosleep(&delay, NULL);
    if (context->interrupt) {
        assert(pthread_kill(context->waiter, SIGUSR1) == 0);
        nanosleep(&delay, NULL);
    }
    assert(write(context->fd, "x", 1) == 1);
    return NULL;
}
static int64_t now_ms(void) {
    struct timespec now;
    assert(clock_gettime(CLOCK_MONOTONIC, &now) == 0);
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}
static int wait_for(void *ring, uint64_t wanted, uint32_t mask) {
    uint64_t ids[128];
    uint32_t flags[128];
    int64_t deadline = now_ms() + 1000;
    for (;;) {
        int64_t remaining = deadline - now_ms();
        if (remaining <= 0) return 0;
        int count = ws_uring_wait(ring, ids, flags, 128, (int)remaining);
        assert(count >= 0);
        if (now_ms() >= deadline) return 0;
        /* Пустое уведомление или EINTR не завершают ожидание и не продлевают срок. */
        for (int i = 0; i < count; ++i)
            if (ids[i] == wanted && (flags[i] & mask)) return 1;
    }
}
int main(int argc, char **argv) {
    if (argc > 1 && strcmp(argv[1], "deny") == 0) {
        deny_setup();
        if (argc > 2) { execv(argv[2], &argv[2]); return 1; }
        unsigned before = descriptor_count();
        for (int i = 0; i < 50; ++i) assert(ws_uring_probe() == EPERM);
        assert(descriptor_count() == before);
        assert(ws_uring_fallback_error(EPERM) && !ws_uring_fallback_error(ENOMEM));
        puts("ok denied setup cleanup");
        return 0;
    }
    int probe = ws_uring_probe();
    if (probe) { printf("io_uring unavailable: errno=%d\n", probe); return 77; }
    unsigned before = descriptor_count();
    int epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    assert(epoll_fd >= 0);
    void *ring = ws_uring_new(epoll_fd, 2, 256);
    assert(ring);
    int pair[2];
    assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
    assert(ws_uring_watch(ring, EPOLL_CTL_ADD, pair[0], 1, EPOLLIN) == 0);
    uint64_t ids[128];
    uint32_t flags[128];
    /* Кольцо уже ждёт сокет; запись другого потока должна разбудить epoll через eventfd. */
    assert(ws_uring_wait(ring, ids, flags, 128, 0) == 0);
    pthread_t writer;
    struct writer_context context = {
        .fd = pair[1], .interrupt = argc > 1 && strcmp(argv[1], "interrupt") == 0,
        .waiter = pthread_self()
    };
    if (context.interrupt) {
        struct sigaction action = {.sa_handler = record_interrupt};
        assert(sigemptyset(&action.sa_mask) == 0);
        assert(sigaction(SIGUSR1, &action, NULL) == 0);
    }
    assert(pthread_create(&writer, NULL, send_later, &context) == 0);
    assert(wait_for(ring, 1, EPOLLIN));
    assert(pthread_join(writer, NULL) == 0);
    if (context.interrupt) assert(interruptions > 0);
    char byte;
    assert(read(pair[0], &byte, 1) == 1 && byte == 'x');
    assert(ws_uring_wait(ring, ids, flags, 128, 0) == 0);
    /* Изменение интереса отменяет старую операцию без доставки её позднего CQE. */
    assert(ws_uring_watch(ring, EPOLL_CTL_MOD, pair[0], 1, EPOLLOUT) == 0);
    assert(wait_for(ring, 1, EPOLLOUT));
    assert(ws_uring_watch(ring, EPOLL_CTL_MOD, pair[0], 1, EPOLLIN) == 0);
    assert(ws_uring_wait(ring, ids, flags, 128, 0) == 0);
    assert(ws_uring_forget(ring, 1) == 0);
    close(pair[0]); close(pair[1]);
    assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
    assert(ws_uring_watch(ring, EPOLL_CTL_ADD, pair[0], 2, EPOLLIN) == 0);
    assert(write(pair[1], "y", 1) == 1);
    assert(wait_for(ring, 2, EPOLLIN));
    assert(ws_uring_forget(ring, 2) == 0);
    close(pair[0]); close(pair[1]);
    /* CQ больше выходного массива: все завершения должны дойти после одного уведомления. */
    int sockets[192][2];
    int seen[192] = {0}, total = 0;
    for (unsigned i = 0; i < 192; ++i) {
        assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sockets[i]) == 0);
        assert(ws_uring_watch(ring, EPOLL_CTL_ADD, sockets[i][0], 100 + i, EPOLLIN) == 0);
        assert(write(sockets[i][1], "z", 1) == 1);
    }
    int control = eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(control >= 0);
    struct epoll_event event = {.events = EPOLLIN, .data.u64 = 9999};
    assert(epoll_ctl(epoll_fd, EPOLL_CTL_ADD, control, &event) == 0);
    int got_control = 0;
    for (int turn = 0; turn < 100 && (total < 192 || !got_control); ++turn) {
        int count = ws_uring_wait(ring, ids, flags, 7, 10);
        assert(count >= 0 && count <= 7);
        for (int i = 0; i < count; ++i) {
            if (ids[i] == 9999) {
                uint64_t value;
                assert(read(control, &value, sizeof value) == sizeof value);
                got_control = 1;
            } else {
                assert(ids[i] >= 100 && ids[i] < 292);
                unsigned index = (unsigned)ids[i] - 100;
                assert(!seen[index]);
                seen[index] = 1; ++total;
                assert(read(sockets[index][0], &byte, 1) == 1);
                assert(ws_uring_forget(ring, ids[i]) == 0);
            }
        }
        if (turn == 0) assert(got_control);
    }
    assert(total == 192 && got_control);
    for (int i = 0; i < 192; ++i) { close(sockets[i][0]); close(sockets[i][1]); }
    close(control);
    /* Незавершённый запрос при уничтожении кольца не владеет дескриптором приложения. */
    assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
    assert(ws_uring_watch(ring, EPOLL_CTL_ADD, pair[0], 400, EPOLLIN) == 0);
    assert(ws_uring_wait(ring, ids, flags, 128, 0) == 0);
    ws_uring_free(ring);
    assert(write(pair[1], "a", 1) == 1);
    close(pair[0]); close(pair[1]); close(epoll_fd);
    assert(descriptor_count() == before);
    puts("ok io_uring eventfd, cancellation, generations, CQ batches and fairness");
    return 0;
}
