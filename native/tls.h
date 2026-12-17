#ifndef MOJOLT_TLS_H
#define MOJOLT_TLS_H
#include <stdint.h>

/* The caller owns the socket. All operations on a session are serialized. */
int ws_tls_available(void);
void *ws_tls_context_new(int server, const char *certificate, const char *key,
                         const char *ca_file, const char *ca_path, int minimum, int maximum);
int ws_tls_add_name(void *root, const char *name, void *child);
void ws_tls_context_free(void *context);
void *ws_tls_session_new(void *context, int fd, const char *hostname);
void ws_tls_session_free(void *session);
int ws_tls_error(void *session, char *out, int capacity);
int ws_tls_handshake(void *session);
int64_t ws_tls_read(void *session, void *out, int64_t capacity);
int64_t ws_tls_write(void *session, const void *data, int64_t size);
int ws_tls_shutdown(void *session);
int ws_tls_ready(void *session);
int ws_tls_closing(void *session);
int ws_tls_pending(void *session);
int ws_tls_read_wait(void *session);
int ws_tls_write_wait(void *session);
int ws_tls_interest(void *session, int writing);
#endif
