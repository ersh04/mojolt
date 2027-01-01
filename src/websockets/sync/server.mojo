"""Worker-local level-triggered reactors with an optional thread-per-core manager.

Callbacks receive complete messages on their owning reactor. Different workers
may invoke callbacks simultaneously; a blocking callback stalls its worker.
The default one-worker mode executes directly on the calling thread.
"""
from std.collections import Dict, Optional, Span
from std.memory import ArcPointer, Pointer
from std.ffi import external_call
from mojolt.websockets.aliases import Bytes, DEFAULT_BUFFER_SIZE, DEFAULT_MAX_REQUEST_BODY_SIZE
from mojolt.websockets.frames import CloseCode, Frame, OpCode, MAX_SERVER_CLOSE_BYTES
from mojolt.websockets.server_constants import (
    ServerDefaults, ReactorLimits, WorkerMode, LISTENER_ID, FIRST_CLIENT_ID,
    NO_ROUTE, NO_DEADLINE, NO_EPOCH, UNASSIGNED_ID, TLS_PENDING,
)
from mojolt.websockets.http import HTTPRequest, HTTPResponse, StatusCode, StatusText
from mojolt.websockets.sync.deadlines import Deadlines
from mojolt.websockets.sync.routing import _RouteCaptures, _RoutePattern, _path_boundaries
from mojolt.websockets.treading.budget import QueueBudget, Reservation, DEFAULT_QUEUE_BYTES
from mojolt.websockets.logger import logger
from mojolt.websockets.protocol import CONNECTING, OPEN, CLOSING, CLOSED
from mojolt.websockets.protocol.messages import MessageStream
from mojolt.websockets.protocol.negotiation import Negotiation
from mojolt.websockets.protocol.base import parse_handshake, compact_input, receive_eof, send_text, send_binary, send_ping, send_close, fail
from mojolt.websockets.protocol.server import ServerProtocol
from mojolt.websockets.transport import (
    Transport, Poller, PollEvent, PollOp, IOBackend, READ_EOF, WOULD_BLOCK,
    MAX_POLL_TIMEOUT_MS, now_ms,
)
from mojolt.websockets.tls import TLSServerConfig, TLSContext
from mojolt.websockets.treading.worker_manager import WorkerManager, WorkerReactor
from mojolt.websockets.treading.task_queue import GroupControl, ServerHandle, WorkerControl, WorkerStatus, Task, ConnectionId, WAKE_ID, TASK_TEXT, TASK_BINARY, TASK_CLOSE
from mojolt.websockets.treading.thread import available_cpus, set_current_thread_affinity, set_current_thread_name


struct _Scratch(Movable):
    """Reusable storage owned by one reactor, never shared across callbacks."""
    var read_buffer: Bytes
    var input: Bytes
    var frame: Frame
    var output: Bytes
    var output_charge: Reservation
    var cache_limit: Int

    def __init__(out self, budget: QueueBudget, workers: Int):
        self.read_buffer = Bytes(length=DEFAULT_BUFFER_SIZE, fill=0)
        self.input = Bytes(capacity=DEFAULT_BUFFER_SIZE)
        self.frame = Frame(OpCode.OP_BINARY, Bytes())
        self.output = Bytes()
        self.output_charge = Reservation(budget)
        self.cache_limit = min(
            ReactorLimits.OUTPUT_CACHE_MAX_BYTES,
            budget.limit // ReactorLimits.CACHE_BUDGET_DIVISOR // workers,
        )


struct WSConnection(Movable):
    """Own one client's transport, protocol, message assembly and output queue.

    A queue entry survives a short send or EAGAIN. Its offset advances only by
    the number of bytes the kernel actually accepted. The protocol never writes
    to a socket directly, so automatic Pong/Close replies use the same queue.
    """
    var conn: Transport
    var protocol: ServerProtocol
    var messages: MessageStream
    var outgoing: Bytes
    var outgoing_offset: Int
    var _front: Bytes
    var _front_offset: Int
    var _paused: Bool
    var _buffered: Bool
    var _scheduled: Int
    var _deadline: Int
    var max_pending_bytes: Int
    var accepted_at: Int
    var last_activity: Int
    var closing_at: Int
    var close_timeout_ms: Int
    var close_after_write: Bool
    var _identifier: ConnectionId
    var _server: Optional[ServerHandle]
    var _shutdown_requested: Bool
    var _watch_mask: UInt32
    var tls_ready_at: Int
    var _local_ready: Bool
    var _route: Int
    var _captures: Optional[_RouteCaptures]
    var _output: Reservation
    var _input: Reservation
    var path: String
    var query_string: String
    var subprotocol: String

    def __init__(
        out self, var conn: Transport, var protocol: ServerProtocol,
        max_pending_bytes: Int = ServerDefaults.MAX_PENDING_BYTES,
        close_timeout_ms: Int = ServerDefaults.CLOSE_TIMEOUT_MS,
        budget: QueueBudget = QueueBudget(),
    ):
        self.conn = conn^
        self.protocol = protocol^
        self.messages = MessageStream()
        self.outgoing = Bytes()
        self.outgoing_offset = 0
        self._front = Bytes()
        self._front_offset = 0
        self._paused = False
        self._buffered = False
        self._scheduled = NO_DEADLINE
        self._deadline = NO_DEADLINE
        self.max_pending_bytes = max_pending_bytes
        self.accepted_at = now_ms()
        self.last_activity = self.accepted_at
        self.closing_at = NO_DEADLINE
        self.close_timeout_ms = close_timeout_ms
        self.close_after_write = False
        self._identifier = ConnectionId(WorkerMode.LOCAL_ID, UNASSIGNED_ID, NO_EPOCH)
        self._server = None
        self._shutdown_requested = False
        self._watch_mask = self.conn.interest()
        self.tls_ready_at = self.accepted_at if self.conn.tls_ready() else TLS_PENDING
        self._local_ready = False
        self._route = NO_ROUTE
        self._captures = None
        self._output = Reservation(budget)
        self._input = Reservation(budget)
        self.path = ""
        self.query_string = ""
        self.subprotocol = ""

    def path_param(self, name: String) -> Optional[String]:
        """Get a named path segment from the successful upgrade."""
        if self._captures:
            return self._captures.value().get(name)
        return None

    def wildcard_tail(self) -> Optional[String]:
        """Get the raw suffix matched by a terminal wildcard."""
        if self._captures:
            return self._captures.value().tail
        return None

    def _invoke_close(mut self, callback: CloseHandler, code: Int, reason: String):
        try:
            callback(self, code, reason)
        except error:
            logger.debug("Close handler failed: ", error)

    def _notify_close(mut self, router: Router):
        if self._route == NO_ROUTE:
            return
        ref route = router.handlers[self._route]
        self._route = NO_ROUTE
        var group_close: Optional[CloseHandler] = None
        if route._group:
            group_close = route._group.value()._on_close
        if not route.on_close and not group_close:
            return
        var received = self.protocol.get_close_rcvd()
        var code = Int(received.value().code) if received else CloseCode.CLOSE_CODE_ABNORMAL_CLOSURE
        var reason = received.value().reason if received else ""
        if route.on_close:
            self._invoke_close(route.on_close.value(), code, reason)
        if group_close:
            self._invoke_close(group_close.value(), code, reason)

    def identifier(self) -> ConnectionId:
        """Return a run-scoped ID suitable for cross-thread commands."""
        return self._identifier

    def server_handle(self) raises -> ServerHandle:
        """Copy the thread-safe command handle, without borrowing this client.

        Single-threaded applications enable handles by calling Server.handle
        before serving. Multi-worker servers always expose a handle.
        """
        if not self._server:
            raise Error("Call Server.handle before serving to enable cross-thread operations")
        return self._server.value().copy()

    def request_shutdown(mut self) raises:
        """Request graceful server shutdown from a callback without joining."""
        self._shutdown_requested = True
        if self._server:
            self._server.value().shutdown()

    def pending(self) -> Int:
        return len(self._front) - self._front_offset + len(self.outgoing) - self.outgoing_offset

    def _prepare(mut self, extra: Int, reserve: Int, closing: Bool = False) raises:
        # Keep one maximum-size Close available even at the data queue limit.
        var limit = self.max_pending_bytes + (MAX_SERVER_CLOSE_BYTES if closing else 0)
        var needed = self.pending() + extra
        if needed > limit:
            raise Error("Outgoing queue limit exceeded")
        var held = self._front.capacity() + self.outgoing.capacity() + reserve
        if len(self.outgoing) + extra <= self.outgoing.capacity() and (
            held == self._output.size or self._output.resize(held)
        ):
            return

        # Freeze a large prefix instead of copying it when the queue grows.
        var tail = len(self.outgoing) - self.outgoing_offset
        if not self._front and tail >= ReactorLimits.GATHER_THRESHOLD_BYTES and not self.conn.has_tls():
            var capacity = min(limit - tail, max(extra, tail))
            if self._output.resize(self.outgoing.capacity() + capacity + reserve):
                self._front = self.outgoing^
                self._front_offset = self.outgoing_offset
                self.outgoing = Bytes(capacity=capacity)
                self.outgoing_offset = 0
                return
        var capacity = min(
            limit - (self.pending() - tail),
            max(tail + extra, ReactorLimits.OUTPUT_GROWTH_FACTOR * tail),
        )
        if self._output.resize(self._front.capacity() + capacity + reserve):
            var next = Bytes(capacity=capacity)
            next.extend(self.outgoing[self.outgoing_offset:])
            self.outgoing = next^
        else:
            # At the global limit reclaim slack and already transmitted bytes.
            if not self._output.resize(needed + reserve):
                raise Error("Server queue budget exceeded")
            var next = Bytes(capacity=needed)
            next.extend(self._front[self._front_offset:])
            next.extend(self.outgoing[self.outgoing_offset:])
            self._front = Bytes()
            self._front_offset = 0
            self.outgoing = next^
        self.outgoing_offset = 0

    def collect(mut self, *, handshake: Bool = False) raises:
        var closing = self.protocol.get_state() == CLOSING and self.closing_at == NO_DEADLINE
        if self.protocol.writes:
            var reserve = MAX_SERVER_CLOSE_BYTES if self.protocol.get_state() == OPEN and not handshake else 0
            self._prepare(len(self.protocol.writes), reserve, closing)
            self.outgoing.extend(self.protocol.writes[:])
            self.protocol.writes = Bytes()
        if closing:
            self.closing_at = now_ms()
        if self.protocol.get_eof_sent():
            self.close_after_write = True

    def _send_message(mut self, opcode: Int, message: Span[Byte, _]) raises:
        if self.protocol.compression_active():
            if opcode == OpCode.OP_TEXT:
                send_text(self.protocol, Bytes(message))
            else:
                send_binary(self.protocol, Bytes(message))
            self.collect()
            return
        if self.protocol.writes:
            self.collect()
        self.protocol.validate_payload(opcode, message, True)
        self._prepare(Frame.header_size(len(message)) + len(message), MAX_SERVER_CLOSE_BYTES)
        Frame.append_header(self.outgoing, opcode, len(message))
        self.outgoing.extend(message)

    def send_text(mut self, message: String) raises:
        self._send_message(OpCode.OP_TEXT, message.as_bytes())

    def send_binary(mut self, message: Bytes) raises:
        self.send_binary(message[:])

    def send_binary(mut self, message: Span[Byte, _]) raises:
        self._send_message(OpCode.OP_BINARY, message)

    def _check_pressure(mut self):
        var high = min(
            ReactorLimits.HIGH_WATER_MAX_BYTES,
            self.max_pending_bytes - self.max_pending_bytes // ReactorLimits.HEADROOM_DIVISOR,
        )
        if self.protocol.get_state() != OPEN or self.pending() <= high // ReactorLimits.RESUME_DIVISOR:
            self._paused = False
        elif self.pending() >= high:
            self._paused = True

    def ping(mut self, data: Bytes = Bytes()) raises:
        send_ping(self.protocol, data)
        self.collect()

    def is_text(self) -> Bool:
        return self.messages.opcode == OpCode.OP_TEXT

    def close(mut self, code: Int = CloseCode.CLOSE_CODE_NORMAL_CLOSURE, reason: String = "") raises:
        """Start the closing handshake; the reactor enforces its deadline."""
        if self.protocol.get_state() == OPEN:
            send_close(self.protocol, code, reason)
            self.collect()
        elif self.protocol.get_state() == CONNECTING:
            self.abort()

    def abort(mut self):
        """Immediately release the transport after an unrecoverable failure."""
        self.conn.close()
        self.protocol.set_state(CLOSED)

    def _swap_output(mut self, mut scratch: _Scratch):
        # The reservation always follows its buffer, even after a short write.
        swap(self.outgoing, scratch.output)
        swap(self._output, scratch.output_charge)

    def flush(mut self, flags: UInt32 = PollEvent.NONE) raises:
        """Advance a write or TLS shutdown without blocking."""
        self._flush(flags, 0)

    def _flush(mut self, flags: UInt32, retain_bytes: Int) raises:
        if self.conn.is_closed():
            return
        if self.conn.tls_closing():
            if flags & self.conn.interest() != PollEvent.NONE and self.conn.shutdown_step():
                self.conn.close()
                self.protocol.set_state(CLOSED)
            return
        if not self.conn.tls_ready() or self.conn.read_wait() == PollEvent.WRITE:
            return
        var waiting = self.conn.write_wait()
        if self.pending() > 0 and waiting != PollEvent.NONE and flags & waiting == PollEvent.NONE:
            return
        # Bound work per connection per reactor turn.
        var budget = ReactorLimits.WRITE_BATCH_BYTES
        while self.pending() > 0 and budget > 0:
            var prefix = len(self._front) - self._front_offset
            var count: Int
            if prefix > 0:
                var first = min(prefix, budget)
                var second = min(len(self.outgoing), budget - first)
                count = self.conn.try_writev(
                    self._front[self._front_offset:self._front_offset + first],
                    self.outgoing[:second],
                )
            else:
                var end = min(len(self.outgoing), self.outgoing_offset + budget)
                count = self.conn.try_write(self.outgoing[self.outgoing_offset:end])
            if count == WOULD_BLOCK:
                return
            if count <= 0:
                raise Error("send made no progress")
            budget -= count
            if prefix > 0:
                self._front_offset += min(prefix, count)
                if self._front_offset == len(self._front):
                    _ = self._output.resize(self._output.size - self._front.capacity())
                    self._front = Bytes()
                    self._front_offset = 0
            self.outgoing_offset += max(0, count - prefix)
        if self.pending() == 0:
            if self._output.size > retain_bytes or self.close_after_write:
                self.outgoing = Bytes()
                _ = self._output.resize(0)
            else:
                self.outgoing.clear()
            self.outgoing_offset = 0
            if self.close_after_write:
                if self.closing_at == NO_DEADLINE:
                    self.closing_at = now_ms()
                if self.conn.shutdown_step():
                    self.conn.close()
                    self.protocol.set_state(CLOSED)


comptime ConnHandler = def(mut conn: WSConnection, data: Span[Byte, _]) raises thin -> None


comptime MessageHandler = def(mut conn: WSConnection, data: Bytes) raises thin -> None
comptime _BorrowedHandler = def(mut conn: WSConnection, buffer: Bytes, start: Int, length: Int) raises thin -> None
comptime OpenHandler = def(mut conn: WSConnection) raises thin -> None
comptime CloseHandler = def(mut conn: WSConnection, code: Int, reason: String) raises thin -> None
comptime RequestHandler = def(request: HTTPRequest) raises thin -> Optional[HTTPResponse]


def _dispatch[handler: ConnHandler](mut conn: WSConnection, data: Bytes) raises:
    handler(conn, data[:])


def _dispatch_borrowed[handler: ConnHandler](mut conn: WSConnection, buffer: Bytes, start: Int, length: Int) raises:
    handler(conn, buffer[start:start + length])


def _missing(mut conn: WSConnection, data: Span[Byte, _]) raises:
    raise Error("No WebSocket route configured")


struct RouteGroup(Copyable, Movable):
    """Apply shared settings to routes registered under a fixed path prefix."""

    var _prefix: String
    var _check_request: Optional[RequestHandler]
    var _on_open: Optional[OpenHandler]
    var _on_close: Optional[CloseHandler]
    var _max_message_size: Optional[Int]
    var _max_pending_bytes: Optional[Int]

    def __init__(
        out self, prefix: String, *, check_request: Optional[RequestHandler] = None,
        on_open: Optional[OpenHandler] = None, on_close: Optional[CloseHandler] = None,
        max_message_size: Optional[Int] = None, max_pending_bytes: Optional[Int] = None,
    ) raises:
        if (not prefix.startswith("/") or "?" in prefix or "#" in prefix
            or (prefix != "/" and prefix.endswith("/"))):
            raise Error("Invalid route group prefix: ", prefix)
        if ("*" in prefix or "{" in prefix or "}" in prefix) and _RoutePattern(prefix).dynamic:
            raise Error("Route group prefix must be a literal path: ", prefix)
        if ((max_message_size and max_message_size.value() <= 0)
            or (max_pending_bytes and max_pending_bytes.value() < ReactorLimits.MIN_PENDING_BYTES)):
            raise Error("Invalid route group limits")
        self._prefix = prefix
        self._check_request = check_request
        self._on_open = on_open
        self._on_close = on_close
        self._max_message_size = max_message_size
        self._max_pending_bytes = max_pending_bytes

    def _join(self, path: String) -> String:
        if self._prefix == "/":
            return path
        return self._prefix if path == "/" else self._prefix + path


struct Route(Copyable, Movable):
    var handler: MessageHandler
    var on_open: Optional[OpenHandler]
    var on_close: Optional[CloseHandler]
    var check_request: Optional[RequestHandler]
    var subprotocols: List[String]
    var compression: Bool
    var _borrowed_handler: Optional[_BorrowedHandler]
    var _borrowed_source: MessageHandler
    var _pattern: Optional[_RoutePattern]
    var _group: Optional[RouteGroup]

    def _borrowed(self) -> Optional[_BorrowedHandler]:
        # Thin callbacks occupy one pointer word. Replacing the public handler
        # must disable the cached adapter and preserve owned-handler semantics.
        if (Pointer(to=self.handler).unsafe_bitcast[Int]()[]
            != Pointer(to=self._borrowed_source).unsafe_bitcast[Int]()[]):
            return None
        return self._borrowed_handler

    def __init__(out self, handler: MessageHandler, on_open: Optional[OpenHandler],
        on_close: Optional[CloseHandler], check_request: Optional[RequestHandler],
        var subprotocols: List[String], compression: Bool, *,
        borrowed_handler: Optional[_BorrowedHandler] = None,
        var pattern: Optional[_RoutePattern] = None, var group: Optional[RouteGroup] = None):
        self.handler = handler
        self.on_open = on_open
        self.on_close = on_close
        self.check_request = check_request
        self.subprotocols = subprotocols^
        self.compression = compression
        self._borrowed_handler = borrowed_handler
        self._borrowed_source = handler
        self._pattern = pattern^
        self._group = group^

    def _rejection(self, request: HTTPRequest) raises -> Optional[HTTPResponse]:
        if self._group:
            var check = self._group.value()._check_request
            if check:
                var rejected = check.value()(request)
                if rejected:
                    return rejected^
        if self.check_request:
            return self.check_request.value()(request)
        return None


struct Router(Copyable, Movable):
    """Match the raw, case-sensitive URI path once before switching protocols."""
    var routes: Dict[String, Int]
    var handlers: List[Route]
    var fallback: Int
    var _pattern_routes: List[Int]

    def __init__(out self):
        self.routes = Dict[String, Int]()
        self.handlers = List[Route]()
        self.fallback = NO_ROUTE
        self._pattern_routes = List[Int]()

    def add[handler: ConnHandler](mut self, path: String, *, on_open: Optional[OpenHandler] = None,
        on_close: Optional[CloseHandler] = None, check_request: Optional[RequestHandler] = None,
        subprotocols: List[String] = List[String](), compression: Bool = ServerDefaults.COMPRESSION,
        var group: Optional[RouteGroup] = None) raises:
        if not path.startswith("/") or "?" in path or "#" in path:
            raise Error("Invalid route: ", path)
        var full_path = group.value()._join(path) if group else path
        _ = Negotiation(subprotocols).offer()
        var index = len(self.handlers)
        var pattern: Optional[_RoutePattern] = None
        if "*" in full_path or "{" in full_path or "}" in full_path:
            var parsed = _RoutePattern(full_path)
            if parsed.dynamic:
                var position = len(self._pattern_routes)
                for i in range(len(self._pattern_routes)):
                    ref existing = self.handlers[self._pattern_routes[i]]._pattern.value()
                    var order = parsed.compare(existing)
                    if order == 0:
                        raise Error("Duplicate route template: ", full_path)
                    if order > 0:
                        position = i
                        break
                self._pattern_routes.insert(position, index)
                pattern = parsed^
        if not pattern:
            if full_path in self.routes:
                raise Error("Duplicate route: ", full_path)
            self.routes[full_path] = index
        self.handlers.append(Route(
            _dispatch[handler], on_open, on_close, check_request, subprotocols.copy(), compression,
            borrowed_handler=_dispatch_borrowed[handler], pattern=pattern^, group=group^,
        ))

    def resolve(self, path: String) raises -> Int:
        var exact = self.routes.get(path)
        if exact:
            return exact.value()
        if self._pattern_routes:
            return self._resolve_template(path)
        return self.fallback

    @no_inline
    def _resolve_template(self, path: String) raises -> Int:
        if path.startswith("/"):
            var bounds = _path_boundaries(path)
            for route in self._pattern_routes:
                if self.handlers[route]._pattern.value().matches(path, bounds):
                    return route
        return self.fallback

    def handshake(self, mut protocol: ServerProtocol, request: HTTPRequest) raises -> Tuple[Int, HTTPResponse]:
        """Resolve the route and prepare an HTTP response without any socket I/O."""
        var path = request.uri.path
        var route = self.resolve(path)
        if route != NO_ROUTE:
            protocol.negotiation.protocols = self.handlers[route].subprotocols.copy()
            protocol.negotiation.compression = self.handlers[route].compression
        var response = protocol.accept(request)
        if response.status_code == StatusCode.SWITCHING_PROTOCOLS:
            if route == NO_ROUTE:
                response = protocol.reject(StatusCode.NOT_FOUND, StatusText.NOT_FOUND, "Unknown WebSocket route")
            else:
                ref selected = self.handlers[route]
                var rejection = selected._rejection(request)
                if rejection:
                    if rejection.value().status_code < StatusCode.MULTIPLE_CHOICES:
                        raise Error("Request validation must return a rejection or None")
                    response = rejection.take()
                elif selected._group:
                    var limit = selected._group.value()._max_message_size
                    if limit:
                        protocol.max_size = min(protocol.max_size, limit.value())
        return (route, response^)


struct Server[handler: ConnHandler = _missing](Movable, WorkerReactor):
    """Run an independent reactor per worker with a shared queue budget."""
    var host: String
    var port: Int
    var max_request_body_size: Int
    var max_connections: Int
    var max_pending_bytes: Int
    var handshake_timeout_ms: Int
    var idle_timeout_ms: Int
    var close_timeout_ms: Int
    var origins: Optional[List[String]]
    var ln: Transport
    var clients: Dict[UInt64, WSConnection]
    var router: Router
    var budget: QueueBudget
    var _deadlines: Deadlines
    var _ready: List[UInt64]
    var _handshakes: Int
    var next_id: UInt64
    var accept_paused_until: Int
    var running: Bool
    var _workers: Optional[WorkerManager]
    var _control: Optional[ArcPointer[GroupControl]]
    var _worker_id: Int
    var _is_worker: Bool
    var _stopping_deadline: Int
    var worker_count: Int
    var cpu_affinity: Bool
    var affinity_strict: Bool
    var task_queue_capacity: Int
    var shutdown_timeout_ms: Int
    var startup_timeout_ms: Int
    var backlog: Int
    var tls: Optional[TLSServerConfig]
    var _tls_context: Optional[TLSContext]
    var tls_handshake_timeout_ms: Int
    var max_tls_handshakes: Int
    var io_backend: String
    var io_uring_entries: Int

    def __init__(
        out self, host: String, port: Int,
        max_request_body_size: Int = DEFAULT_MAX_REQUEST_BODY_SIZE,
        max_connections: Int = ServerDefaults.MAX_CONNECTIONS,
        max_pending_bytes: Int = ServerDefaults.MAX_PENDING_BYTES,
        handshake_timeout_ms: Int = ServerDefaults.HANDSHAKE_TIMEOUT_MS,
        idle_timeout_ms: Int = ServerDefaults.IDLE_TIMEOUT_MS,
        close_timeout_ms: Int = ServerDefaults.CLOSE_TIMEOUT_MS,
        origins: Optional[List[String]] = None,
        *,
        worker_count: Int = ServerDefaults.WORKER_COUNT,
        cpu_affinity: Bool = ServerDefaults.CPU_AFFINITY,
        affinity_strict: Bool = ServerDefaults.AFFINITY_STRICT,
        task_queue_capacity: Int = ServerDefaults.TASK_QUEUE_CAPACITY,
        shutdown_timeout_ms: Int = ServerDefaults.SHUTDOWN_TIMEOUT_MS,
        startup_timeout_ms: Int = ServerDefaults.STARTUP_TIMEOUT_MS,
        backlog: Int = ServerDefaults.BACKLOG,
        tls: Optional[TLSServerConfig] = None,
        tls_handshake_timeout_ms: Int = ServerDefaults.TLS_HANDSHAKE_TIMEOUT_MS,
        max_tls_handshakes: Int = ServerDefaults.MAX_TLS_HANDSHAKES,
        io_backend: String = IOBackend.DEFAULT,
        io_uring_entries: Int = ServerDefaults.IO_URING_ENTRIES,
        router: Optional[Router] = None,
        max_queue_bytes: Int = DEFAULT_QUEUE_BYTES,
    ) raises:
        if not IOBackend.supported(io_backend) or not IOBackend.valid_entries(io_uring_entries):
            raise Error("Invalid io_uring configuration")
        IOBackend.check_capacity(io_backend, max_connections)
        if tls_handshake_timeout_ms <= 0 or max_tls_handshakes <= 0:
            raise Error("Invalid TLS limits")
        if (worker_count < WorkerMode.AUTO or task_queue_capacity <= 0
            or shutdown_timeout_ms <= 0 or startup_timeout_ms <= 0 or backlog <= 0):
            raise Error("Invalid worker configuration")
        if (max_queue_bytes < ReactorLimits.MIN_QUEUE_BYTES
            or max_pending_bytes < ReactorLimits.MIN_PENDING_BYTES
            or max_connections <= 0 or max_request_body_size <= 0
            or handshake_timeout_ms <= 0
            or idle_timeout_ms <= 0 or close_timeout_ms <= 0):
            raise Error("Invalid server limits")
        self.host = host
        self.port = port
        self.max_request_body_size = max_request_body_size
        self.max_connections = max_connections
        self.max_pending_bytes = max_pending_bytes
        self.handshake_timeout_ms = handshake_timeout_ms
        self.idle_timeout_ms = idle_timeout_ms
        self.close_timeout_ms = close_timeout_ms
        self.origins = origins.copy()
        self.ln = Transport()
        self.clients = Dict[UInt64, WSConnection]()
        var routes = Router()
        if router:
            routes = router.value().copy()
        else:
            routes.fallback = len(routes.handlers)
            routes.handlers.append(Route(_dispatch[Self.handler], None, None, None, List[String](), ServerDefaults.COMPRESSION, borrowed_handler=_dispatch_borrowed[Self.handler]))
        self.router = routes^
        self.budget = QueueBudget(max_queue_bytes)
        self._deadlines = Deadlines()
        self._ready = List[UInt64]()
        self._handshakes = 0
        self.next_id = FIRST_CLIENT_ID
        self.accept_paused_until = NO_DEADLINE
        self.running = False
        self._workers = None
        self._control = None
        self._worker_id = WorkerMode.LOCAL_ID
        self._is_worker = False
        self._stopping_deadline = NO_DEADLINE
        self.worker_count = worker_count
        self.cpu_affinity = cpu_affinity
        self.affinity_strict = affinity_strict
        self.task_queue_capacity = task_queue_capacity
        self.shutdown_timeout_ms = shutdown_timeout_ms
        self.startup_timeout_ms = startup_timeout_ms
        self.backlog = backlog
        self.tls = tls.copy()
        self._tls_context = None
        self.tls_handshake_timeout_ms = tls_handshake_timeout_ms
        self.max_tls_handshakes = max_tls_handshakes
        self.io_backend = io_backend
        self.io_uring_entries = io_uring_entries

    def __deinit__(deinit self):
        self.shutdown()

    def run_worker(mut self, group: ArcPointer[GroupControl], worker: Int, cpu: Int) raises:
        """Initialize and run local resources exclusively on a native worker."""
        self._control = group.copy()
        self.budget = group.ptr()[].budget.copy()
        self._worker_id = worker
        self._is_worker = True
        set_current_thread_name(String(WorkerMode.THREAD_NAME_PREFIX, worker))
        if cpu > WorkerMode.UNPINNED:
            try:
                set_current_thread_affinity(List[Int](length=1, fill=cpu))
            except error:
                if self.affinity_strict:
                    raise error
                logger.warn("Worker affinity was not applied: ", error)
        self._init_tls()
        self.ln.listen(self.host, self.port, reuse_port=True, backlog=self.backlog)
        self._serve_local()

    def __enter__(mut self) -> ServerSession[Self.handler, origin_of(self)]:
        return ServerSession[Self.handler, origin_of(self)](Pointer(to=self))

    def __exit__(mut self):
        self.shutdown()

    def handle(mut self) raises -> ServerHandle:
        """Enable and return a shareable command handle before serving.

        The default direct mode allocates no mailbox unless requested. Multi-
        worker bind creates its group before returning a handle. Handles from
        a terminated run reject subsequent submissions.
        """
        if self.worker_count != WorkerMode.DIRECT and not self._workers:
            self.bind()
        if self.worker_count == WorkerMode.DIRECT and self._control:
            if self._control.value().ptr()[].worker_handle(WorkerMode.LOCAL_ID).snapshot()[0] >= WorkerStatus.FINISHED:
                self._control = None
        if not self._control:
            self._control = ArcPointer(GroupControl(WorkerMode.DIRECT, self.task_queue_capacity, self.max_request_body_size, self.budget))
        return ServerHandle(self._control.value())

    def _init_tls(mut self) raises:
        if self.tls and not self._tls_context:
            self._tls_context = TLSContext.server(self.tls.value())

    def bind(mut self) raises:
        """Bind a direct listener or start all independent reuseport workers.

        Multi-worker initialization is a barrier: successful return means all
        event loops are ready. Port zero is resolved once for the whole group.
        Failure stops and joins partial startup before releasing resources.
        """
        if self._workers:
            raise Error("Workers are already started")
        self._stopping_deadline = NO_DEADLINE
        if self.worker_count == WorkerMode.DIRECT:
            self._init_tls()
            if self._control:
                if self._control.value().ptr()[].worker_handle(WorkerMode.LOCAL_ID).snapshot()[0] >= WorkerStatus.FINISHED:
                    self._control = ArcPointer(GroupControl(WorkerMode.DIRECT, self.task_queue_capacity, self.max_request_body_size, self.budget))
            self.ln.listen(self.host, self.port, backlog=self.backlog)
            self.port = self.ln.port()
            return
        var available = available_cpus()
        var count = len(available) if self.worker_count == WorkerMode.AUTO else self.worker_count
        self.worker_count = count
        if count == WorkerMode.DIRECT:
            self.bind()
            return
        self.ln.listen(self.host, self.port, reuse_port=True, backlog=self.backlog)
        self.port = self.ln.port()
        try:
            var reactors = List[Self](capacity=count)
            var cpus = List[Int](capacity=count)
            for i in range(count):
                reactors.append(Self(
                    self.host, self.port, self.max_request_body_size, self.max_connections,
                    self.max_pending_bytes, self.handshake_timeout_ms, self.idle_timeout_ms,
                    self.close_timeout_ms, self.origins,
                    affinity_strict=self.affinity_strict, task_queue_capacity=self.task_queue_capacity,
                    shutdown_timeout_ms=self.shutdown_timeout_ms, backlog=self.backlog,
                    tls=self.tls, tls_handshake_timeout_ms=self.tls_handshake_timeout_ms,
                    max_tls_handshakes=self.max_tls_handshakes,
                    router=self.router.copy(), io_backend=self.io_backend, io_uring_entries=self.io_uring_entries,
                ))
                cpus.append(available[i % len(available)] if self.cpu_affinity else WorkerMode.UNPINNED)
            var manager = WorkerManager(count, self.task_queue_capacity, self.max_request_body_size, self.startup_timeout_ms, self.budget)
            manager.start(reactors^, cpus)
            self._control = manager.group.copy()
            self._workers = manager^
            self.running = True
        finally:
            # Only worker listeners participate in distribution after startup.
            self.ln.close()

    def serve_forever(mut self) raises:
        """Serve on this thread or supervise workers until graceful termination."""
        if not self._workers and self.ln.is_closed():
            self.bind()
        if self._workers:
            try:
                self._workers.value().wait()
            finally:
                self.shutdown()
            return
        self._serve_local()

    def _serve_local(mut self) raises:
        """Own one epoll instance and run only this reactor's connection state."""
        var poller = Poller(self.io_backend, self.max_connections, self.io_uring_entries)
        poller.watch(PollOp.ADD, self.ln.fd, LISTENER_ID)
        if self._control:
            var control = self._control.value().ptr()[].worker_handle(self._worker_id)
            poller.watch(PollOp.ADD, control.descriptor(), WAKE_ID)
            control.mark_ready()
            self._control.value().ptr()[].changed.signal()
        self.running = True
        try:
            self._loop(poller)
        finally:
            poller.close()
            self.shutdown()

    def _begin_shutdown(mut self, poller: Poller) raises:
        """Stop accepting and start close handshakes under one absolute deadline."""
        if self._stopping_deadline > NO_DEADLINE:
            return
        self._stopping_deadline = now_ms() + self.shutdown_timeout_ms
        self.accept_paused_until = NO_DEADLINE
        self.ln.close()
        var ids = List[UInt64]()
        for entry in self._deadlines.heap:
            ids.append(entry.id)
        for id in ids:
            ref client = self.clients[id]
            try:
                client.close(CloseCode.CLOSE_CODE_GOING_AWAY, "Server shutdown")
                client.flush()
            except error:
                logger.debug("Connection close failed: ", error)
                client.abort()
            if client.conn.is_closed():
                self._remove(poller, id)
            else:
                Self._refresh(client, poller, self._deadlines, self._ready,
                              self.idle_timeout_ms, self.tls_handshake_timeout_ms, self.handshake_timeout_ms)

    def _remove(mut self, poller: Poller, id: UInt64) raises:
        poller.forget(id)
        self._deadlines.remove(id)
        var client = self.clients.pop(id)
        if client.tls_ready_at == TLS_PENDING:
            self._handshakes -= 1
        client.abort()
        client._notify_close(self.router)

    @staticmethod
    def _refresh(mut client: WSConnection, poller: Poller, mut deadlines: Deadlines,
                 mut ready: List[UInt64], idle_ms: Int, tls_ms: Int, handshake_ms: Int) raises:
        var id = client._identifier.value
        var deadline = client.last_activity + idle_ms
        if client.tls_ready_at == TLS_PENDING:
            deadline = client.accepted_at + tls_ms
        elif client.closing_at > NO_DEADLINE:
            deadline = client.closing_at + client.close_timeout_ms
        elif client.protocol.get_state() == CONNECTING:
            deadline = client.tls_ready_at + handshake_ms
        client._deadline = deadline
        # A later deadline can wait until the heap entry becomes due.
        if client._scheduled == NO_DEADLINE or deadline < client._scheduled:
            deadlines.schedule(id, deadline)
            client._scheduled = deadline
        client._check_pressure()
        if (not client._local_ready and not client._paused and not client.close_after_write
            and client.conn.tls_ready() and not client.conn.tls_closing()
            and client.conn.write_wait() != PollEvent.WRITE and client.conn.read_wait() != PollEvent.WRITE
            and (client._buffered or client.conn.pending_plaintext() > 0)):
            ready.append(id)
            client._local_ready = True
        var mask = client.conn.interest(client.pending() > 0)
        # A half-closed socket stays readable at EOF while its last write blocks.
        var draining = client.close_after_write and client.pending() > 0
        if (client._paused or draining) and client.conn.write_wait() != PollEvent.READ:
            mask = PollEvent.WRITE
        if mask != client._watch_mask:
            poller.watch_mask(PollOp.MODIFY, client.conn.fd, id, mask)
            client._watch_mask = mask

    @staticmethod
    def _service(router: Router, mut client: WSConnection, mut scratch: _Scratch, flags: UInt32, tls_timeout_ms: Int, handshake_timeout_ms: Int) raises:
        """Resume the pending operation on the owning worker."""
        if client.conn.is_closed():
            return
        if not client.conn.tls_ready():
            if now_ms() - client.accepted_at >= tls_timeout_ms:
                raise Error("TLS handshake timeout")
            if not client.conn.handshake_step():
                return
            if now_ms() - client.accepted_at >= tls_timeout_ms:
                raise Error("TLS handshake timeout")
            client.tls_ready_at = now_ms()
            client.last_activity = client.tls_ready_at
        var opening = client.protocol.get_state() == CONNECTING
        if opening and now_ms() - client.tls_ready_at >= handshake_timeout_ms:
            raise Error("WebSocket handshake timeout")
        if client.conn.tls_closing():
            client.flush(flags)
            return
        if client.conn.write_wait() != PollEvent.NONE:
            client.flush(flags)
            if client.conn.is_closed() or client.conn.write_wait() == PollEvent.WRITE:
                return
        var retry_read = client.conn.read_wait() == PollEvent.WRITE
        if retry_read and flags & PollEvent.WRITE == PollEvent.NONE:
            return
        var reading = retry_read or (not client._paused and (
            client._buffered or flags & PollEvent.READ_OR_EOF != PollEvent.NONE
            or client.conn.pending_plaintext() > 0
        ))
        # Lend an empty buffer and its charge to only one connection at a time.
        # A partial write leaves both with the connection until it drains.
        var borrow = reading and client.pending() == 0
        if borrow:
            client._swap_output(scratch)
        if reading:
            Self._read(router, client, scratch)
        if opening and now_ms() - client.tls_ready_at >= handshake_timeout_ms:
            raise Error("WebSocket handshake timeout")
        if not client.conn.is_closed():
            client.collect()
            client._flush(flags, scratch.cache_limit if borrow else 0)
        if borrow and client.pending() == 0:
            client._swap_output(scratch)

    def _tasks(mut self, poller: Poller, mut batch: List[Task]) raises:
        """Apply a bounded batch after releasing the producer mutex."""
        var control = self._control.value().ptr()[].worker_handle(self._worker_id)
        if control.take_batch(batch):
            self._begin_shutdown(poller)
            return
        if control.storage.ptr()[].take_reload() and self.tls:
            try:
                var replacement = TLSContext.server(self.tls.value())
                self._tls_context = replacement^
            except error:
                logger.warn("Keeping previous TLS certificates: ", error)
        for i in range(len(batch)):
            ref task = batch[i]
            var id = task.connection.value
            if id not in self.clients or self._stopping_deadline > NO_DEADLINE:
                task.payload = Bytes()
                task.reservation = None
                continue
            ref client = self.clients[id]
            if client.protocol.get_state() != OPEN:
                continue
            try:
                if task.kind == TASK_TEXT or task.kind == TASK_BINARY:
                    var opcode = OpCode.OP_TEXT if task.kind == TASK_TEXT else OpCode.OP_BINARY
                    # Both reservations share the worker group's budget. Keep
                    # the payload charged until _prepare accounts for its wire size.
                    client._output.absorb(task.reservation.value())
                    task.reservation = None
                    client._send_message(opcode, task.payload[:])
                    task.payload = Bytes()
                elif task.kind == TASK_CLOSE:
                    task.reservation = None
                    client.close(task.code, task.reason)
                client.flush()
            except error:
                logger.debug("Worker command failed: ", error)
                task.payload = Bytes()
                client.abort()
            if client.conn.is_closed():
                self._remove(poller, id)
            else:
                Self._refresh(client, poller, self._deadlines, self._ready,
                              self.idle_timeout_ms, self.tls_handshake_timeout_ms, self.handshake_timeout_ms)
        batch.clear()

    def _dispatch_ready(mut self, poller: Poller, mut scratch: _Scratch, id: UInt64, flags: UInt32) raises:
        if id not in self.clients:
            return
        ref client = self.clients[id]
        if flags == PollEvent.NONE:
            client._local_ready = False
        var opening_tls = client.tls_ready_at == TLS_PENDING
        try:
            Self._service(self.router, client, scratch, flags, self.tls_handshake_timeout_ms, self.handshake_timeout_ms)
            if flags & PollEvent.ERROR != PollEvent.NONE:
                client.abort()
        except error:
            logger.debug("Connection failed: ", error)
            client.abort()
        if opening_tls and client.tls_ready_at != TLS_PENDING:
            self._handshakes -= 1
        var stop = client._shutdown_requested
        if client.conn.is_closed():
            self._remove(poller, id)
        else:
            Self._refresh(client, poller, self._deadlines, self._ready,
                          self.idle_timeout_ms, self.tls_handshake_timeout_ms, self.handshake_timeout_ms)
        if stop:
            self._begin_shutdown(poller)

    def _loop(mut self, mut poller: Poller) raises:
        var batch = List[Task](capacity=self.task_queue_capacity if self._control else 0)
        var workers = len(self._control.value().ptr()[].workers) if self._control else WorkerMode.DIRECT
        var scratch = _Scratch(self.budget, workers)
        var local = List[UInt64]()
        while self.running:
            var now = now_ms()
            if self._stopping_deadline and (not self.clients or now >= self._stopping_deadline):
                break
            if self.accept_paused_until and now >= self.accept_paused_until:
                poller.watch(PollOp.ADD, self.ln.fd, LISTENER_ID)
                self.accept_paused_until = NO_DEADLINE
            while self._deadlines.heap and self._deadlines.heap[0].time <= now:
                var expired = self._deadlines.heap[0].id
                ref client = self.clients[expired]
                if client._deadline > now:
                    self._deadlines.schedule(expired, client._deadline)
                    client._scheduled = client._deadline
                else:
                    self._remove(poller, expired)
            if self._stopping_deadline and not self.clients:
                break
            var until = now + MAX_POLL_TIMEOUT_MS
            if self._deadlines.heap:
                until = min(until, self._deadlines.heap[0].time)
            if self.accept_paused_until:
                until = min(until, self.accept_paused_until)
            if self._stopping_deadline:
                until = min(until, self._stopping_deadline)
            swap(local, self._ready)
            var count = poller.wait(0 if local else max(0, until - now_ms()))
            for i in range(count):
                var id = poller.ids[i]
                if id == WAKE_ID:
                    self._tasks(poller, batch)
                elif id == LISTENER_ID:
                    if not self._stopping_deadline:
                        self._accept(poller)
                else:
                    self._dispatch_ready(poller, scratch, id, poller.flags[i])
            for id in local:
                self._dispatch_ready(poller, scratch, id, PollEvent.NONE)
            local.clear()

    def _accept(mut self, poller: Poller) raises:
        # Bound accept work as well as read/write work in each reactor turn.
        for _ in range(ReactorLimits.ACCEPT_BATCH):
            var fd: Int32
            try:
                fd = self.ln.accept()
            except error:
                # Resource exhaustion must not terminate existing connections or
                # spin continuously on a readable listener that cannot accept.
                logger.warn("Temporarily pausing accept: ", error)
                poller.watch(PollOp.DELETE, self.ln.fd, LISTENER_ID)
                self.accept_paused_until = now_ms() + ReactorLimits.ACCEPT_RETRY_MS
                return
            if fd == WOULD_BLOCK:
                return
            var conn = Transport(fd)
            if len(self.clients) >= self.max_connections or (self._tls_context and self._handshakes >= self.max_tls_handshakes):
                conn.close()
                continue
            if self.next_id >= WAKE_ID:
                raise Error("Connection ID space exhausted")
            var id = self.next_id
            self.next_id += 1
            if self._tls_context:
                try:
                    conn.start_tls(self._tls_context.value())
                    self._handshakes += 1
                except error:
                    logger.debug("TLS session creation failed: ", error)
                    conn.close()
                    continue
            poller.watch_mask(PollOp.ADD, fd, id, conn.interest())
            self.clients[id] = WSConnection(conn^, ServerProtocol(self.origins, max_size=self.max_request_body_size), self.max_pending_bytes, self.close_timeout_ms, self.budget)
            ref client = self.clients[id]
            client._identifier = ConnectionId(self._worker_id, id, NO_EPOCH)
            if self._control:
                var group = self._control.value()
                client._identifier = ConnectionId(self._worker_id, id, group.ptr()[].epoch)
                client._server = ServerHandle(group)
            Self._refresh(client, poller, self._deadlines, self._ready,
                          self.idle_timeout_ms, self.tls_handshake_timeout_ms, self.handshake_timeout_ms)

    @staticmethod
    def _upgrade(router: Router, mut client: WSConnection) raises:
        var request = parse_handshake(client.protocol)
        if not request:
            return
        _ = client.protocol.events_received()
        var result = router.handshake(client.protocol, request.value())
        var route = result[0]
        ref response = result[1]
        client.protocol.send_response(response)
        client.collect(handshake=True)
        if response.status_code == StatusCode.SWITCHING_PROTOCOLS:
            client.path = request.value().uri.path
            client.query_string = request.value().uri.query_string
            client.subprotocol = client.protocol.negotiation.selected
            ref selected = router.handlers[route]
            client._route = route
            if selected._pattern:
                client._captures = selected._pattern.value().captures(client.path)
            if selected._group:
                ref group = selected._group.value()
                if group._max_pending_bytes:
                    client.max_pending_bytes = min(client.max_pending_bytes, group._max_pending_bytes.value())
                if group._on_open:
                    group._on_open.value()(client)
            if selected.on_open:
                selected.on_open.value()(client)

    @staticmethod
    @no_inline
    def _dispatch_short_binary(router: Router, mut client: WSConnection, mut scratch: _Scratch, count: Int) raises -> Int:
        # Borrow only worker storage, which callbacks cannot mutate through client.
        if (count < ReactorLimits.BORROW_MIN_READ_BYTES
            or client.protocol.get_state() != OPEN or client.protocol.reader.buffer
            or client.protocol.get_curr_size() or client.protocol.compression_active()
            or client.conn.has_tls() or client._route == NO_ROUTE):
            return 0
        var direct = router.handlers[client._route]._borrowed()
        if not direct:
            return 0
        var consumed = 0
        while count - consumed >= ReactorLimits.SHORT_MASKED_HEADER_BYTES:
            if (client.protocol.get_state() != OPEN or client.conn.is_closed()
                or client.protocol.get_curr_size() or client.protocol.get_discard_sent()):
                break
            client._check_pressure()
            if client._paused:
                break
            var wire_size: Int
            try:
                wire_size = Frame._decode_short_binary(
                    scratch.read_buffer, consumed, count, client.protocol.remaining_size(),
                )
            except:
                # The general parser produces the protocol-specific Close.
                break
            if wire_size == 0:
                break
            var start = consumed + ReactorLimits.SHORT_MASKED_HEADER_BYTES
            var end = consumed + wire_size
            var length = end - start
            var payload = scratch.read_buffer[start:end]
            client.protocol._validate_incoming_payload(OpCode.OP_BINARY, payload, True)
            client.messages.opcode = OpCode.OP_BINARY
            consumed = end
            try:
                direct.value()(client, scratch.read_buffer, start, length)
            except error:
                logger.debug("Handler failed: ", error)
                if client.protocol.get_state() == OPEN:
                    fail(client.protocol, CloseCode.CLOSE_CODE_INTERNAL_ERROR, "Handler failed")
                break
        return consumed

    @staticmethod
    def _read(router: Router, mut client: WSConnection, mut scratch: _Scratch) raises:
        for _ in range(ReactorLimits.READ_BATCH):
            if client.conn.write_wait() == PollEvent.WRITE or client.close_after_write:
                return
            var short_read = False
            if client._buffered:
                client._buffered = False
            else:
                var count = client.conn.try_read_into(scratch.read_buffer)
                if count == WOULD_BLOCK:
                    return
                if count == READ_EOF:
                    receive_eof(client.protocol)
                    client.close_after_write = True
                    client.collect()
                    return
                # A short TCP read can yield to writes and the other ready sockets.
                # Level-triggered polling will report more bytes or EOF. TLS can
                # still have buffered records and its own retry requirements.
                short_read = count < len(scratch.read_buffer) and not client.conn.has_tls()
                client.last_activity = now_ms()
                if not client.protocol.get_discard_sent():
                    var consumed = 0
                    if count >= ReactorLimits.BORROW_MIN_READ_BYTES:
                        consumed = Self._dispatch_short_binary(router, client, scratch, count)
                    if consumed < count and not client.protocol.get_discard_sent():
                        if not client.protocol.reader.buffer:
                            swap(client.protocol.reader.buffer, scratch.input)
                        client.protocol.reader.feed_span(scratch.read_buffer[consumed:count])
            if client.protocol.get_state() == CONNECTING:
                try:
                    Self._upgrade(router, client)
                except error:
                    if client.protocol.get_state() == OPEN:
                        fail(client.protocol, CloseCode.CLOSE_CODE_INTERNAL_ERROR, "Open handler failed")
                    elif not client.protocol.get_eof_sent():
                        var response = client.protocol.reject(
                            StatusCode.BAD_REQUEST, StatusText.BAD_REQUEST, "Invalid WebSocket handshake"
                        )
                        client.protocol.send_response(response)
                    client.collect()
                    return
            # Dispatch before consuming the next frame, which may be Close.
            while client.protocol.get_state() != CONNECTING and not client.conn.is_closed():
                client._check_pressure()
                if client._paused:
                    client._buffered = client.protocol.reader.offset < len(client.protocol.reader.buffer)
                    break
                if not client.messages.pull_into(client.protocol, scratch.frame):
                    break
                if not scratch.frame.is_data() or client.protocol.get_state() != OPEN:
                    client.collect()
                    continue
                if client._input.size:
                    _ = client._input.resize(0)
                var handler = router.handlers[client._route].handler
                try:
                    handler(client, scratch.frame.data)
                except error:
                    logger.debug("Handler failed: ", error)
                    if client.protocol.get_state() == OPEN:
                        fail(client.protocol, CloseCode.CLOSE_CODE_INTERNAL_ERROR, "Handler failed")
                    break
            compact_input(client.protocol)
            var held = client.messages.partial.capacity() + client.protocol.negotiation.compressed.capacity()
            ref input = client.protocol.reader.buffer
            if not input:
                if input.capacity() > scratch.input.capacity():
                    swap(input, scratch.input)
                input = Bytes()
            else:
                # A short prefix must not pin the worker's entire read buffer.
                if input.capacity() > max(
                    ReactorLimits.INPUT_COMPACT_MIN_BYTES,
                    ReactorLimits.INPUT_COMPACT_RATIO * len(input),
                ):
                    var remainder = Bytes(input[:])
                    if input.capacity() <= ReactorLimits.MAX_SCRATCH_BYTES and input.capacity() > scratch.input.capacity():
                        input.clear()
                        swap(input, scratch.input)
                    input = remainder^
                held += input.capacity()
            if scratch.frame.data.capacity() > ReactorLimits.MAX_SCRATCH_BYTES:
                scratch.frame.data = Bytes()
            if held != client._input.size and not client._input.resize(held):
                raise Error("Server input queue budget exceeded")
            client.collect()
            if short_read or client._paused or client.close_after_write or client.conn.is_closed():
                return

    def address(self) -> String:
        var host = "[" + self.host + "]" if ":" in self.host else self.host
        return host + ":" + String(self.port)

    def shutdown(mut self):
        """Join managed workers or release this reactor's local resources.

        The owner calls this method. Concurrent callers use ServerHandle,
        whose shutdown request never joins or touches connection objects.
        """
        if self._workers:
            try:
                if self._workers.value().on_worker_thread():
                    self._workers.value().handle().shutdown()
                    return
                self._workers.value().shutdown()
                self._workers = None
            except error:
                logger.error("Could not join server workers: ", error)
                external_call["abort", NoneType]()
        self.running = False
        for entry in self._deadlines.heap:
            try:
                ref client = self.clients[entry.id]
                client.abort()
                client._notify_close(self.router)
            except error:
                logger.error("Missing connection: ", error)
        self.clients.clear()
        self._tls_context = None
        self._deadlines.heap.clear()
        self._deadlines.positions.clear()
        self._ready.clear()
        self._handshakes = 0
        self.ln.close()
        if self._control and not self._is_worker:
            try:
                var control = self._control.value().ptr()[].worker_handle(WorkerMode.LOCAL_ID)
                if control.snapshot()[0] < WorkerStatus.FINISHED:
                    control.finish()
                var group = self._control.value().ptr().unsafe_mut_cast[True]()
                group[].changed.owner.close()
            except error:
                logger.error("Could not close server controls: ", error)
                external_call["abort", NoneType]()


def serve[handler: ConnHandler](host: String, port: Int) raises -> Server[handler]:
    return Server[handler](host, port)


@fieldwise_init
struct ServerSession[handler: ConnHandler, origin: MutOrigin](ImplicitlyCopyable):
    # The session is a tracked borrow; it cannot outlive the server owner.
    var pointer: Pointer[mut=True, Server[Self.handler], Self.origin]
    def serve_forever(self) raises:
        self.pointer[].serve_forever()
    def shutdown(self):
        self.pointer[].shutdown()
    def address(self) -> String:
        return self.pointer[].address()
