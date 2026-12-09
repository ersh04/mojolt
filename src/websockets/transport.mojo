"""Own a socket and TLS session, yielding when network readiness is required.

A result of -2 requests a retry in the direction required by that operation.
Only the synchronous client uses the waiting facade backed by poll.
"""

from std.collections import Span
from std.ffi import external_call
from std.memory import OptionalPointer
from mojolt.websockets.aliases import Bytes, DEFAULT_BUFFER_SIZE
from mojolt.websockets.tls import TLSContext, TLSHandle, tls_error


def now_ms() -> Int:
    return external_call["ws_now_ms", Int]()


def transport_error(operation: String) -> Error:
    return Error(operation, ": errno=", external_call["ws_errno", Int32]())


struct Transport(Movable):
    # The sole fd owner releases TLS before closing the socket.
    var fd: Int32
    var _tls: TLSHandle
    def __init__(out self, fd: Int32 = -1):
        self.fd = fd
        self._tls = None
    def __deinit__(deinit self):
        if self._tls:
            external_call["ws_tls_session_free", NoneType](self._tls)
        if self.fd >= 0:
            _ = external_call["ws_close", Int32](self.fd)
    def close(mut self):
        if self._tls:
            external_call["ws_tls_session_free", NoneType](self._tls)
            self._tls = None
        if self.fd >= 0:
            _ = external_call["ws_close", Int32](self.fd)
            self.fd = -1
    def is_closed(self) -> Bool:
        return self.fd < 0
    def port(self) raises -> Int:
        var result = external_call["ws_port", Int32](self.fd)
        if result < 0:
            raise transport_error("getsockname")
        return Int(result)
    def listen(mut self, var host: String, port: Int, reuse_port: Bool = False, backlog: Int = 128) raises:
        if port < 0 or port > 65535 or backlog < 1:
            raise Error("Invalid port")
        var fd = external_call["ws_listen_config", Int32](host.as_c_string_span(), Int32(port), Int32(reuse_port), Int32(backlog))
        if fd < 0:
            raise transport_error("listen")
        self.close()
        self.fd = fd
    def connect(mut self, var host: String, port: Int, timeout_ms: Int) raises:
        if port < 1 or port > 65535 or timeout_ms <= 0:
            raise Error("Invalid connection parameters")
        var fd = external_call["ws_connect", Int32](host.as_c_string_span(), Int32(port), Int32(timeout_ms))
        if fd < 0:
            raise transport_error("connect")
        self.close()
        self.fd = fd
    def accept(self) raises -> Int32:
        var result = external_call["ws_accept", Int32](self.fd)
        if result == -1:
            raise transport_error("accept")
        return result
    def start_tls(mut self, context: TLSContext, var hostname: String = "") raises:
        if self.fd < 0 or self._tls:
            raise Error("TLS requires an open socket without an existing TLS session")
        self._tls = external_call["ws_tls_session_new", TLSHandle](context.handle, self.fd, hostname.as_c_string_span())
        if not self._tls:
            raise tls_error()
    def has_tls(self) -> Bool:
        return Bool(self._tls)
    def tls_ready(self) -> Bool:
        return not self._tls or external_call["ws_tls_ready", Int32](self._tls) == 1
    def tls_closing(self) -> Bool:
        return Bool(self._tls) and external_call["ws_tls_closing", Int32](self._tls) == 1
    def pending_plaintext(self) -> Int:
        return Int(external_call["ws_tls_pending", Int32](self._tls)) if self._tls else 0
    def read_wait(self) -> UInt32:
        return UInt32(external_call["ws_tls_read_wait", Int32](self._tls)) if self._tls else 1
    def write_wait(self) -> UInt32:
        return UInt32(external_call["ws_tls_write_wait", Int32](self._tls)) if self._tls else 0
    def interest(self, writing: Bool = False) -> UInt32:
        if self._tls:
            return UInt32(external_call["ws_tls_interest", Int32](self._tls, Int32(writing)))
        return UInt32(1 | (4 if writing else 0))
    def handshake_step(self) raises -> Bool:
        if not self._tls:
            return True
        var status = external_call["ws_tls_handshake", Int32](self._tls)
        if status == -1:
            raise tls_error(self._tls)
        return status == 1
    def handshake(self, deadline: Int) raises:
        while not self.handshake_step():
            self.wait(self.interest() == 4, deadline)
        if now_ms() >= deadline:
            raise Error("TLS handshake timeout")
    def shutdown_step(self) raises -> Bool:
        if not self._tls:
            return True
        var status = external_call["ws_tls_shutdown", Int32](self._tls)
        if status == -1:
            raise tls_error(self._tls)
        return status == 1
    def finish(self, deadline: Int) raises:
        while not self.shutdown_step():
            self.wait(self.interest() == 4, deadline)
    def try_read(self, mut buffer: Bytes) raises -> Int:
        # C writes into initialized storage; only the filled prefix reaches the caller.
        buffer.resize(DEFAULT_BUFFER_SIZE, fill=0)
        var count: Int
        if self._tls:
            count = external_call["ws_tls_read", Int](self._tls, buffer.unsafe_ptr(), len(buffer))
        else:
            count = external_call["ws_recv", Int](self.fd, buffer.unsafe_ptr(), len(buffer))
        if count < 0:
            buffer.clear()
            if count == -2 or count == -3:
                return -2
            if self._tls:
                raise tls_error(self._tls)
            raise transport_error("recv")
        buffer.resize(count, fill=0)
        return count
    def try_write(self, data: Span[Byte, _]) raises -> Int:
        var count: Int
        if self._tls:
            count = external_call["ws_tls_write", Int](self._tls, data.unsafe_ptr(), len(data))
        else:
            count = external_call["ws_send", Int](self.fd, data.unsafe_ptr(), len(data))
        if count == -1:
            if self._tls:
                raise tls_error(self._tls)
            raise transport_error("send")
        return -2 if count == -3 else count
    def wait(self, writing: Bool, deadline: Int) raises:
        # Retries and interruptions share one absolute deadline.
        while True:
            var remaining = deadline - now_ms()
            if remaining <= 0:
                raise Error("Timeout")
            var result = external_call["ws_poll", Int32](self.fd, Int32(writing), Int32(min(remaining, 2147483647)))
            if result > 0:
                return
            if result == 0:
                raise Error("Timeout")
            if result != -2:
                raise transport_error("poll")
    def read(self, mut buffer: Bytes, timeout_ms: Int = 30000) raises -> Int:
        var deadline = now_ms() + timeout_ms
        while True:
            var count = self.try_read(buffer)
            if count != -2:
                return count
            self.wait(self.read_wait() == 4, deadline)
    def write(self, data: Bytes, timeout_ms: Int = 30000) raises -> Int:
        # The server uses try_write and a queue; this waiting facade belongs to the client.
        var deadline = now_ms() + timeout_ms
        var offset = 0
        while offset < len(data):
            if now_ms() >= deadline:
                raise Error("Timeout")
            var count = self.try_write(data[offset:])
            if count == -2:
                self.wait(self.write_wait() != 1, deadline)
            elif count <= 0:
                raise Error("send made no progress")
            else:
                offset += count
        return offset


def io_uring_available() -> Bool:
    """Проверить создание кольца и регистрацию eventfd в текущем окружении."""
    return external_call["ws_uring_probe", Int32]() == 0


struct Poller(Movable):
    """Объединить завершения io_uring и обычные события в существующем epoll."""
    var owner: Transport
    var _uring: OptionalPointer[UInt8, MutUntrackedOrigin]
    var ids: List[UInt64]
    var flags: List[UInt32]

    def __init__(out self, io_backend: String = "epoll", max_connections: Int = 1024, io_uring_entries: Int = 256) raises:
        if io_backend not in ("epoll", "io_uring", "auto"):
            raise Error("Expected io_backend epoll, io_uring, or auto")
        if io_uring_entries < 2 or io_uring_entries > 32768 or max_connections < 1:
            raise Error("Invalid io_uring limits")
        var fd = external_call["ws_epoll_create", Int32]()
        if fd < 0:
            raise transport_error("epoll_create1")
        self.owner = Transport(fd)
        self._uring = None
        self.ids = List[UInt64](length=128, fill=0)
        self.flags = List[UInt32](length=128, fill=0)
        if io_backend != "epoll":
            if max_connections > 32768:
                raise Error("io_uring supports at most 32768 connections per worker")
            self._uring = external_call["ws_uring_new", OptionalPointer[UInt8, MutUntrackedOrigin]](fd, UInt32(io_uring_entries), UInt32(max_connections))
            if not self._uring:
                var error = external_call["ws_errno", Int32]()
                if io_backend != "auto" or external_call["ws_uring_fallback_error", Int32](error) == 0:
                    raise Error("io_uring initialization: errno=", error)

    def __deinit__(deinit self):
        if self._uring:
            external_call["ws_uring_free", NoneType](self._uring)

    def close(mut self):
        if self._uring:
            external_call["ws_uring_free", NoneType](self._uring)
            self._uring = None
        self.owner.close()

    def using_io_uring(self) -> Bool:
        return Bool(self._uring)

    def forget(self, id: UInt64) raises:
        if self._uring and external_call["ws_uring_forget", Int32](self._uring, id) != 0:
            raise transport_error("io_uring poll cancellation")

    def watch(self, operation: Int, fd: Int32, id: UInt64, writing: Bool = False) raises:
        # Слушающий сокет и канал управления сохраняют прямую регистрацию в epoll.
        if external_call["ws_epoll_watch", Int32](self.owner.fd, Int32(operation), fd, id, Int32(writing)) != 0:
            raise transport_error("epoll_ctl")

    def watch_mask(self, operation: Int, fd: Int32, id: UInt64, mask: UInt32) raises:
        if self._uring:
            if external_call["ws_uring_watch", Int32](self._uring, Int32(operation), fd, id, mask) != 0:
                raise transport_error("io_uring poll registration")
        elif external_call["ws_epoll_watch_mask", Int32](self.owner.fd, Int32(operation), fd, id, mask) != 0:
            raise transport_error("epoll_ctl")

    def wait(mut self, timeout_ms: Int) raises -> Int:
        var count: Int32
        if self._uring:
            count = external_call["ws_uring_wait", Int32](self._uring, self.ids.unsafe_ptr(), self.flags.unsafe_ptr(), Int32(128), Int32(timeout_ms))
        else:
            count = external_call["ws_epoll_wait", Int32](self.owner.fd, self.ids.unsafe_ptr(), self.flags.unsafe_ptr(), Int32(128), Int32(timeout_ms))
        if count == -1:
            raise transport_error("reactor wait")
        return max(0, Int(count))
