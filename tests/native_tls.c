#define _GNU_SOURCE
#include "tls.h"
#include <assert.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

struct pair { void *client, *server; int fd[2]; };
static void fail(void *session) {
    char error[512];
    ws_tls_error(session, error, sizeof error);
    fprintf(stderr, "%s\n", error);
    abort();
}
static struct pair open_pair(char **argv) {
    struct pair pair;
    assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, pair.fd) == 0);
    int small = 4096;
    assert(setsockopt(pair.fd[0], SOL_SOCKET, SO_SNDBUF, &small, sizeof small) == 0);
    void *server = ws_tls_context_new(1, argv[1], argv[2], "", "", 12, 13);
    void *client = ws_tls_context_new(0, "", "", argv[3], "", 12, 13);
    if (!server || !client) fail(NULL);
    pair.server = ws_tls_session_new(server, pair.fd[1], "");
    pair.client = ws_tls_session_new(client, pair.fd[0], "localhost");
    if (!pair.server || !pair.client) fail(NULL);
    /* Sessions retain both the SSL context and their BIO method independently. */
    ws_tls_context_free(server);
    ws_tls_context_free(client);
    for (int i = 0; i < 1000 && (!ws_tls_ready(pair.server) || !ws_tls_ready(pair.client)); ++i) {
        if (ws_tls_handshake(pair.client) == -1) fail(pair.client);
        if (ws_tls_handshake(pair.server) == -1) fail(pair.server);
    }
    assert(ws_tls_ready(pair.client) && ws_tls_ready(pair.server));
    return pair;
}
static void release_pair(struct pair pair) {
    ws_tls_session_free(pair.client);
    ws_tls_session_free(pair.server);
    /* Releasing SSL and BIO must leave their borrowed descriptors open. */
    assert(fcntl(pair.fd[0], F_GETFD) >= 0);
    assert(fcntl(pair.fd[1], F_GETFD) >= 0);
    close(pair.fd[0]); close(pair.fd[1]);
}
int main(int argc, char **argv) {
    assert(argc == 4 && ws_tls_available());
    struct pair pair = open_pair(argv);
    unsigned char original[16384], moved[16384], received[16384];
    for (size_t i = 0; i < sizeof original; ++i) original[i] = (unsigned char)i;
    memcpy(moved, original, sizeof moved);
    unsigned char scratch;
    assert(ws_tls_read(pair.client, &scratch, 1) == -2);
    /* Waiting for an ordinary read must not suppress a new application write. */
    assert(ws_tls_interest(pair.client, 1) == 5);
    int64_t sent = ws_tls_write(pair.client, original, sizeof original);
    assert(sent == -3 && ws_tls_write_wait(pair.client) == 4);
    assert(ws_tls_interest(pair.client, 1) == 4);
    assert(ws_tls_read(pair.client, &scratch, 1) == -3);
    size_t read = 0;
    int buffered = 0;
    for (int i = 0; i < 10000 && (sent < 0 || read < sizeof received); ++i) {
        int64_t count = ws_tls_read(pair.server, received + read, read ? (int64_t)(sizeof received - read) : 1);
        if (count == -1) fail(pair.server);
        if (count > 0) read += (size_t)count;
        if (ws_tls_pending(pair.server) > 0) buffered = 1;
        /* A caller may move its queue because the native retry block stays stable. */
        if (sent < 0) sent = ws_tls_write(pair.client, moved, sizeof moved);
        if (sent == -1) fail(pair.client);
    }
    assert(sent == sizeof original && read == sizeof original && buffered);
    assert(memcmp(original, received, sizeof original) == 0);
    int client_done = 0, server_done = 0;
    for (int i = 0; i < 1000 && (!client_done || !server_done); ++i) {
        if (!client_done) {
            int status = ws_tls_shutdown(pair.client);
            if (status == -1) fail(pair.client);
            client_done = status == 1;
        }
        if (!server_done) {
            int status = ws_tls_shutdown(pair.server);
            if (status == -1) fail(pair.server);
            server_done = status == 1;
        }
    }
    assert(client_done && server_done);
    release_pair(pair);

    pair = open_pair(argv);
    sent = ws_tls_write(pair.client, original, sizeof original);
    assert(sent == -3);
    moved[0] ^= 1;
    assert(ws_tls_write(pair.client, moved, sizeof moved) == -1);
    char error[512];
    ws_tls_error(pair.client, error, sizeof error);
    assert(strstr(error, "changed pending plaintext"));
    release_pair(pair);

    pair = open_pair(argv);
    ws_tls_session_free(pair.server);
    close(pair.fd[1]);
    signal(SIGPIPE, SIG_DFL);
    assert(ws_tls_write(pair.client, original, sizeof original) == -1);
    ws_tls_session_free(pair.client);
    close(pair.fd[0]);
    puts("ok native TLS ownership, retries, buffered input, shutdown and SIGPIPE");
    return 0;
}
