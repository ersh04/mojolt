#include "tls.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Negative results indicate failure, read readiness, or write readiness. */
#define TLS_FAILURE (-1)
#define TLS_READ (-2)
#define TLS_WRITE (-3)
#define READ_MASK 1
#define WRITE_MASK 4
#define WRITE_BLOCK 16384
static _Thread_local char context_error[512];

#ifdef MOJOLT_TLS_OPENSSL
#include <strings.h>
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/x509v3.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <stdatomic.h>
#include <limits.h>

struct tls_context {
    SSL_CTX *ssl;
    BIO_METHOD *method;
    atomic_int references;
    int server;
    char name[254];
    struct tls_context *names, *next;
};
struct tls_session {
    struct tls_context *context;
    SSL *ssl;
    int fd;
    int ready, closing, failed;
    int handshake_wait, read_wait, write_wait, shutdown_wait;
    unsigned char *block;
    size_t block_size;
    char error[512];
};

/* The adapter borrows fd and suppresses SIGPIPE for its own writes only. */
static int socket_read(BIO *bio, char *out, int capacity) {
    struct tls_session *session = BIO_get_data(bio);
    BIO_clear_retry_flags(bio);
    ssize_t count;
    do { count = recv(session->fd, out, (size_t)capacity, 0); }
    while (count < 0 && errno == EINTR);
    if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) BIO_set_retry_read(bio);
    return (int)count;
}
static int socket_write(BIO *bio, const char *data, int size) {
    struct tls_session *session = BIO_get_data(bio);
    BIO_clear_retry_flags(bio);
    ssize_t count;
    do { count = send(session->fd, data, (size_t)size, MSG_NOSIGNAL); }
    while (count < 0 && errno == EINTR);
    if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) BIO_set_retry_write(bio);
    return (int)count;
}
static long socket_control(BIO *bio, int command, long number, void *pointer) {
    (void)bio; (void)number; (void)pointer;
    return command == BIO_CTRL_FLUSH ? 1 : 0;
}
static int socket_create(BIO *bio) {
    BIO_set_init(bio, 1);
    BIO_set_shutdown(bio, BIO_NOCLOSE);
    return 1;
}
static int socket_destroy(BIO *bio) { (void)bio; return 1; }

static void save_error(char *out, const char *operation, int system_error) {
    unsigned long code = ERR_get_error();
    char detail[256] = "";
    if (code) ERR_error_string_n(code, detail, sizeof detail);
    snprintf(out, 512, "%s: %s%s%s", operation, detail[0] ? detail : "TLS failure",
             system_error ? "; errno=" : "", system_error ? strerror(system_error) : "");
    ERR_clear_error();
}
static int protocol_version(int version) {
    return version == 12 ? TLS1_2_VERSION : version == 13 ? TLS1_3_VERSION : 0;
}
int ws_tls_available(void) { return 1; }
void ws_tls_context_free(void *raw) {
    struct tls_context *context = raw;
    if (!context || atomic_fetch_sub(&context->references, 1) != 1) return;
    while (context->names) {
        struct tls_context *child = context->names;
        context->names = child->next;
        ws_tls_context_free(child);
    }
    SSL_CTX_free(context->ssl);
    BIO_meth_free(context->method);
    free(context);
}
void *ws_tls_context_new(int server, const char *certificate, const char *key,
                         const char *ca_file, const char *ca_path, int minimum, int maximum) {
    ERR_clear_error();
    context_error[0] = 0;
    if (!protocol_version(minimum) || !protocol_version(maximum) || minimum > maximum) {
        snprintf(context_error, sizeof context_error, "Invalid TLS version range");
        return NULL;
    }
    struct tls_context *context = calloc(1, sizeof *context);
    if (!context) { snprintf(context_error, sizeof context_error, "TLS context allocation failed"); return NULL; }
    atomic_init(&context->references, 1);
    context->server = server;
    context->ssl = SSL_CTX_new(server ? TLS_server_method() : TLS_client_method());
    context->method = BIO_meth_new(BIO_TYPE_SOURCE_SINK, "mojolt socket");
    if (!context->ssl || !context->method ||
        !BIO_meth_set_write(context->method, socket_write) ||
        !BIO_meth_set_read(context->method, socket_read) ||
        !BIO_meth_set_ctrl(context->method, socket_control) ||
        !BIO_meth_set_create(context->method, socket_create) ||
        !BIO_meth_set_destroy(context->method, socket_destroy) ||
        !SSL_CTX_set_min_proto_version(context->ssl, protocol_version(minimum)) ||
        !SSL_CTX_set_max_proto_version(context->ssl, protocol_version(maximum))) goto failure;
    SSL_CTX_set_options(context->ssl, SSL_OP_NO_RENEGOTIATION | SSL_OP_NO_COMPRESSION);
    SSL_CTX_set_max_early_data(context->ssl, 0);
    SSL_CTX_set_read_ahead(context->ssl, 0);
    if (server || certificate[0] || key[0]) {
        if (!certificate[0] || !key[0] ||
            SSL_CTX_use_certificate_chain_file(context->ssl, certificate) != 1 ||
            SSL_CTX_use_PrivateKey_file(context->ssl, key, SSL_FILETYPE_PEM) != 1 ||
            SSL_CTX_check_private_key(context->ssl) != 1) goto failure;
    }
    if (!server || ca_file[0] || ca_path[0]) {
        SSL_CTX_set_verify(context->ssl, SSL_VERIFY_PEER | (server ? SSL_VERIFY_FAIL_IF_NO_PEER_CERT : 0), NULL);
        if (ca_file[0] || ca_path[0]) {
            if (SSL_CTX_load_verify_locations(context->ssl, ca_file[0] ? ca_file : NULL,
                                              ca_path[0] ? ca_path : NULL) != 1) goto failure;
        } else if (SSL_CTX_set_default_verify_paths(context->ssl) != 1) goto failure;
    }
    return context;
failure:
    save_error(context_error, "TLS context", errno);
    ws_tls_context_free(context);
    return NULL;
}
static int choose_name(SSL *ssl, int *alert, void *raw) {
    struct tls_context *root = raw;
    const char *name = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
    if (!name) return SSL_TLSEXT_ERR_NOACK;
    for (struct tls_context *child = root->names; child; child = child->next) {
        if (strcasecmp(name, child->name)) continue;
        if (SSL_set_SSL_CTX(ssl, child->ssl)) return SSL_TLSEXT_ERR_OK;
        *alert = SSL_AD_INTERNAL_ERROR;
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }
    return SSL_TLSEXT_ERR_NOACK;
}

/* Register complete, immutable child contexts before publishing the root. */
int ws_tls_add_name(void *raw, const char *name, void *other) {
    struct tls_context *root = raw, *child = other;
    if (!root || !child || !root->server || !child->server || root == child ||
        !name[0] || strlen(name) >= sizeof child->name || child->name[0]) return -1;
    if (!SSL_CTX_set_tlsext_servername_callback(root->ssl, choose_name) ||
        !SSL_CTX_set_tlsext_servername_arg(root->ssl, root)) return -1;
    strcpy(child->name, name);
    atomic_fetch_add(&child->references, 1);
    child->next = root->names;
    root->names = child;
    return 0;
}
void *ws_tls_session_new(void *raw, int fd, const char *hostname) {
    struct tls_context *context = raw;
    ERR_clear_error();
    struct tls_session *session = calloc(1, sizeof *session);
    if (!session) { snprintf(context_error, sizeof context_error, "TLS session allocation failed"); return NULL; }
    session->context = context;
    atomic_fetch_add(&context->references, 1);
    session->fd = fd;
    session->ssl = SSL_new(context->ssl);
    if (!session->ssl) goto failure;
    BIO *bio = BIO_new(context->method);
    if (!bio) goto failure;
    BIO_set_data(bio, session);
    SSL_set_bio(session->ssl, bio, bio);
    if (context->server) {
        SSL_set_accept_state(session->ssl);
        session->handshake_wait = READ_MASK;
    } else {
        unsigned char address[16];
        if (!hostname[0] || SSL_set1_host(session->ssl, hostname) != 1) goto failure;
        X509_VERIFY_PARAM_set_hostflags(SSL_get0_param(session->ssl), X509_CHECK_FLAG_NEVER_CHECK_SUBJECT);
        if (inet_pton(AF_INET, hostname, address) != 1 && inet_pton(AF_INET6, hostname, address) != 1 &&
            SSL_set_tlsext_host_name(session->ssl, hostname) != 1) goto failure;
        SSL_set_connect_state(session->ssl);
        session->handshake_wait = WRITE_MASK;
    }
    return session;
failure:
    save_error(context_error, "TLS session", errno);
    ws_tls_session_free(session);
    return NULL;
}
void ws_tls_session_free(void *raw) {
    struct tls_session *session = raw;
    if (!session) return;
    SSL_free(session->ssl);
    free(session->block);
    ws_tls_context_free(session->context);
    free(session);
}

/* Classify immediately after the SSL call on the same thread. */
static int classify(struct tls_session *session, int result, int saved_errno, int *waiting) {
    int error = SSL_get_error(session->ssl, result);
    if (error == SSL_ERROR_WANT_READ) { *waiting = READ_MASK; return TLS_READ; }
    if (error == SSL_ERROR_WANT_WRITE) { *waiting = WRITE_MASK; return TLS_WRITE; }
    *waiting = 0;
    if (error == SSL_ERROR_ZERO_RETURN) return 0;
    save_error(session->error, "TLS I/O", error == SSL_ERROR_SYSCALL ? saved_errno : 0);
    session->failed = 1;
    return TLS_FAILURE;
}
int ws_tls_handshake(void *raw) {
    struct tls_session *session = raw;
    if (session->failed) return TLS_FAILURE;
    if (session->ready) return 1;
    ERR_clear_error(); errno = 0;
    int result = SSL_do_handshake(session->ssl), saved_errno = errno;
    if (result == 1) { session->ready = 1; session->handshake_wait = 0; return 1; }
    int status = classify(session, result, saved_errno, &session->handshake_wait);
    if (status == 0) {
        session->failed = 1;
        snprintf(session->error, sizeof session->error, "TLS peer closed during handshake");
        return TLS_FAILURE;
    }
    return status;
}
int64_t ws_tls_read(void *raw, void *out, int64_t capacity) {
    struct tls_session *session = raw;
    if (session->failed || !session->ready || session->closing || capacity < 1) return TLS_FAILURE;
    if (session->write_wait == WRITE_MASK) return TLS_WRITE;
    size_t count = 0;
    ERR_clear_error(); errno = 0;
    int result = SSL_read_ex(session->ssl, out, (size_t)capacity, &count), saved_errno = errno;
    if (result == 1) { session->read_wait = 0; return (int64_t)count; }
    return classify(session, result, saved_errno, &session->read_wait);
}
int64_t ws_tls_write(void *raw, const void *data, int64_t size) {
    struct tls_session *session = raw;
    if (session->failed || !session->ready || session->closing || size < 0) return TLS_FAILURE;
    if (session->read_wait == WRITE_MASK) return TLS_WRITE;
    if (!size) return 0;
    if (!session->block) {
        session->block = malloc(WRITE_BLOCK);
        if (!session->block) {
            session->failed = 1;
            snprintf(session->error, sizeof session->error, "TLS write allocation failed");
            return TLS_FAILURE;
        }
    }
    if (!session->block_size) {
        session->block_size = size < WRITE_BLOCK ? (size_t)size : WRITE_BLOCK;
        memcpy(session->block, data, session->block_size);
    } else if ((uint64_t)size < session->block_size || memcmp(session->block, data, session->block_size)) {
        session->failed = 1;
        snprintf(session->error, sizeof session->error, "TLS retry changed pending plaintext");
        return TLS_FAILURE;
    }
    size_t count = 0;
    ERR_clear_error(); errno = 0;
    int result = SSL_write_ex(session->ssl, session->block, session->block_size, &count), saved_errno = errno;
    if (result == 1) { session->write_wait = 0; session->block_size = 0; return (int64_t)count; }
    int status = classify(session, result, saved_errno, &session->write_wait);
    if (status == 0) {
        session->failed = 1;
        snprintf(session->error, sizeof session->error, "TLS peer closed during write");
        return TLS_FAILURE;
    }
    return status;
}
int ws_tls_shutdown(void *raw) {
    struct tls_session *session = raw;
    if (session->failed || !session->ready || session->block_size) return TLS_FAILURE;
    session->closing = 1;
    ERR_clear_error(); errno = 0;
    int result = SSL_shutdown(session->ssl), saved_errno = errno;
    if (result == 1) { session->shutdown_wait = 0; return 1; }
    /* Zero means close_notify was sent and the peer response is pending, not an error. */
    if (result == 0) { session->shutdown_wait = READ_MASK; return TLS_READ; }
    return classify(session, result, saved_errno, &session->shutdown_wait);
}
int ws_tls_ready(void *raw) { return ((struct tls_session *)raw)->ready; }
int ws_tls_closing(void *raw) { return ((struct tls_session *)raw)->closing; }
int ws_tls_pending(void *raw) { return SSL_pending(((struct tls_session *)raw)->ssl); }
int ws_tls_read_wait(void *raw) { return ((struct tls_session *)raw)->read_wait; }
int ws_tls_write_wait(void *raw) { return ((struct tls_session *)raw)->write_wait; }
int ws_tls_interest(void *raw, int writing) {
    struct tls_session *session = raw;
    if (!session->ready) return session->handshake_wait;
    if (session->closing) return session->shutdown_wait;
    if (session->write_wait == WRITE_MASK || session->read_wait == WRITE_MASK) return WRITE_MASK;
    return READ_MASK | (writing && session->write_wait != READ_MASK ? WRITE_MASK : 0);
}
int ws_tls_error(void *raw, char *out, int capacity) {
    const char *message = raw ? ((struct tls_session *)raw)->error : context_error;
    if (capacity < 1) return 0;
    int count = snprintf(out, (size_t)capacity, "%s", message[0] ? message : "TLS operation failed");
    return count < capacity ? count : capacity - 1;
}
#else
/* The disabled backend preserves the ABI without OpenSSL library references. */
int ws_tls_available(void) { return 0; }
void *ws_tls_context_new(int server, const char *certificate, const char *key,
                         const char *ca_file, const char *ca_path, int minimum, int maximum) {
    (void)server; (void)certificate; (void)key; (void)ca_file; (void)ca_path; (void)minimum; (void)maximum;
    snprintf(context_error, sizeof context_error, "TLS is disabled; rebuild with --tls openssl");
    return NULL;
}
void ws_tls_context_free(void *context) { (void)context; }
int ws_tls_add_name(void *root, const char *name, void *child) {
    (void)root; (void)name; (void)child; return -1;
}
void *ws_tls_session_new(void *context, int fd, const char *hostname) { (void)context; (void)fd; (void)hostname; return NULL; }
void ws_tls_session_free(void *session) { (void)session; }
int ws_tls_error(void *session, char *out, int capacity) {
    (void)session;
    if (capacity < 1) return 0;
    int count = snprintf(out, (size_t)capacity, "%s", context_error);
    return count < capacity ? count : capacity - 1;
}
int ws_tls_handshake(void *session) { (void)session; return TLS_FAILURE; }
int64_t ws_tls_read(void *session, void *out, int64_t capacity) { (void)session; (void)out; (void)capacity; return TLS_FAILURE; }
int64_t ws_tls_write(void *session, const void *data, int64_t size) { (void)session; (void)data; (void)size; return TLS_FAILURE; }
int ws_tls_shutdown(void *session) { (void)session; return TLS_FAILURE; }
int ws_tls_ready(void *session) { (void)session; return 0; }
int ws_tls_closing(void *session) { (void)session; return 0; }
int ws_tls_pending(void *session) { (void)session; return 0; }
int ws_tls_read_wait(void *session) { (void)session; return 0; }
int ws_tls_write_wait(void *session) { (void)session; return 0; }
int ws_tls_interest(void *session, int writing) { (void)session; (void)writing; return READ_MASK; }
#endif
