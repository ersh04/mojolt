"""A synchronous WebSocket client with bounded network operations.

The transport is nonblocking internally. This API waits for readiness with a
monotonic deadline and presents ordinary blocking send/receive operations.
"""
from std.collections import Optional
from std.memory import Pointer
from std.ffi import external_call
from mojolt.websockets.aliases import Bytes, DEFAULT_BUFFER_SIZE, DEFAULT_MAX_REQUEST_BODY_SIZE
from mojolt.websockets.frames import Frame, OpCode
from mojolt.websockets.protocol import OPEN, CONNECTING, CLOSED
from mojolt.websockets.protocol.messages import MessageStream
from mojolt.websockets.protocol.base import parse_handshake, compact_input, parse_buffer, receive_eof, send_binary, send_continuation, send_text, send_close, send_ping
from mojolt.websockets.protocol.client import ClientProtocol
from mojolt.websockets.transport import Transport, now_ms
from mojolt.websockets.tls import TLSClientConfig, TLSContext
from mojolt.websockets.utils.bytes import gen_token, str_to_bytes
from mojolt.websockets.utils.uri import URI


comptime ClientOpen = def(subprotocol: String) thin -> None
comptime ClientClose = def(code: Int, reason: String) thin -> None


struct Client(Movable):
    var uri: URI
    var conn: Transport
    var protocol: ClientProtocol
    var timeout_ms: Int
    var close_timeout_ms: Int
    var last_message_opcode: Int
    var tls: Optional[TLSClientConfig]
    var tls_handshake_timeout_ms: Int
    var on_open: Optional[ClientOpen]
    var on_close: Optional[ClientClose]
    var reconnect_attempts: Int
    var reconnect_delay_ms: Int
    var _opened: Bool
    var _messages: MessageStream
    var _read_buffer: Bytes

    def __init__(out self, uri: String, max_size: Int = DEFAULT_MAX_REQUEST_BODY_SIZE, timeout_ms: Int = 30000, close_timeout_ms: Int = 5000, origin: Optional[String] = None, *, tls: Optional[TLSClientConfig] = None, tls_handshake_timeout_ms: Int = 10000,
        subprotocols: List[String] = List[String](), compression: Bool = False,
        on_open: Optional[ClientOpen] = None, on_close: Optional[ClientClose] = None,
        reconnect_attempts: Int = 0, reconnect_delay_ms: Int = 250) raises:
        if reconnect_attempts < 0 or reconnect_delay_ms < 1 or reconnect_delay_ms > 30000:
            raise Error("Invalid reconnect policy")
        self.on_open = on_open
        self.on_close = on_close
        self.reconnect_attempts = reconnect_attempts
        self.reconnect_delay_ms = reconnect_delay_ms
        self._opened = False
        self._messages = MessageStream()
        self._read_buffer = Bytes()
        if max_size < 1 or timeout_ms < 1 or close_timeout_ms < 1 or tls_handshake_timeout_ms < 1:
            raise Error("Invalid client limits")
        self.uri = URI.parse(uri)
        if self.uri.scheme != "ws" and self.uri.scheme != "wss":
            raise Error("Expected a ws:// or wss:// URI")
        if tls and not self.uri.is_wss():
            raise Error("TLS configuration requires a wss:// URI")
        self.tls = tls.copy()
        self.tls_handshake_timeout_ms = tls_handshake_timeout_ms
        self.protocol = ClientProtocol(self.uri.copy(), origin=origin, max_size=max_size, subprotocols=subprotocols, compression=compression)
        _ = self.protocol.negotiation.offer()
        self.conn = Transport()
        self.timeout_ms = timeout_ms
        self.close_timeout_ms = close_timeout_ms
        self.last_message_opcode = OpCode.OP_BINARY

    def __enter__(mut self) raises -> ClientSession[origin_of(self)]:
        self.open()
        return ClientSession(Pointer(to=self))

    def subprotocol(self) -> String:
        return self.protocol.negotiation.selected

    def _delay(self, attempt: Int):
        # Randomize the initial retry to avoid synchronized reconnects after outages.
        var delay = min(30000, self.reconnect_delay_ms << min(attempt, 15))
        if attempt == 0:
            delay = 1 + delay * Int(gen_token(1)[0]) // 256
        _ = external_call["usleep", Int32](UInt32(delay * 1000))

    def open(mut self) raises:
        """Retry opening with a fresh nonce and decoder on every connection."""
        if not self.conn.is_closed():
            raise Error("Client is already connected")
        for attempt in range(self.reconnect_attempts + 1):
            if attempt:
                self._delay(attempt - 1)
            try:
                self._open_once()
                return
            except error:
                if attempt == self.reconnect_attempts or self.protocol.get_handshake_exc():
                    raise error

    def _open_once(mut self) raises:
        var fresh = ClientProtocol(self.uri.copy(), origin=self.protocol.origin, max_size=self.protocol.max_size,
                                   subprotocols=self.protocol.negotiation.protocols, compression=self.protocol.negotiation.compression)
        self.protocol = fresh^
        self._messages = MessageStream()
        try:
            var deadline = now_ms() + self.timeout_ms
            self.conn.connect(self.uri.get_hostname(), self.uri.get_port(), self.timeout_ms)
            if now_ms() >= deadline:
                raise Error("Connection timeout")
            if self.uri.is_wss():
                var config = self.tls.value().copy() if self.tls else TLSClientConfig()
                var context = TLSContext.client(config)
                self.conn.start_tls(context, self.uri.get_hostname())
                self.conn.handshake(min(deadline, now_ms() + self.tls_handshake_timeout_ms))
            var request = self.protocol.connect()
            self.protocol.send_request(request)
            if now_ms() >= deadline:
                raise Error("Opening timeout")
            _ = self.conn.write(self.protocol.data_to_send(), max(1, deadline - now_ms()))
            while self.protocol.get_state() == CONNECTING:
                var buffer = Bytes()
                if self.conn.read(buffer, max(1, deadline - now_ms())) == 0:
                    raise Error("EOF during WebSocket handshake")
                MessageStream.feed(self.protocol, buffer)
                _ = parse_handshake(self.protocol)
                if now_ms() >= deadline and self.protocol.get_state() == CONNECTING:
                    raise Error("Handshake timeout")
                if self.protocol.get_handshake_exc():
                    raise self.protocol.get_handshake_exc().value()
            if now_ms() >= deadline:
                raise Error("Opening timeout")
            _ = self.protocol.events_received()
            compact_input(self.protocol)
            self._opened = True
            if self.on_open:
                self.on_open.value()(self.subprotocol())
        except error:
            self.abort()
            raise error

    def __exit__(mut self):
        # Cleanup must not replace an exception raised by the application body.
        try:
            self.close()
        except:
            self.abort()

    def _flush(mut self) raises:
        try:
            _ = self.conn.write(self.protocol.data_to_send(), self.timeout_ms)
        except error:
            self.abort()
            raise error

    def send_binary(mut self, message: Bytes, fin: Bool = True) raises:
        send_binary(self.protocol, message, fin)
        self._flush()
    def send_text(mut self, message: String, fin: Bool = True) raises:
        send_text(self.protocol, str_to_bytes(message), fin)
        self._flush()
    def send_text_bytes(mut self, message: Bytes, fin: Bool = True) raises:
        """Allow a UTF-8 code point to straddle fragment boundaries."""
        send_text(self.protocol, message, fin)
        self._flush()

    def send_continuation(mut self, message: Bytes, fin: Bool = False) raises:
        send_continuation(self.protocol, message, fin=fin)
        self._flush()
    def ping(mut self, data: Bytes = Bytes()) raises:
        send_ping(self.protocol, data)
        self._flush()

    def _next_message(mut self) raises -> Optional[Bytes]:
        """Return at most one complete message before consuming later frames."""
        while True:
            var frame = self._messages.pull(self.protocol)
            if self.protocol.writes:
                self._flush()
            if self.protocol.get_parser_exc():
                self.abort()
                raise self.protocol.get_parser_exc().value()
            if not frame:
                return None
            if frame.value().opcode == OpCode.OP_CLOSE:
                try:
                    self.conn.finish(now_ms() + self.close_timeout_ms)
                finally:
                    self.abort()
                raise Error("EOF: WebSocket closed")
            if frame.value().is_data():
                self.last_message_opcode = frame.value().opcode
                var data = Bytes()
                swap(data, frame.value().data)
                return data^

    def _read_available(mut self) raises:
        if not self._read_buffer:
            self._read_buffer.resize(DEFAULT_BUFFER_SIZE, fill=0)
        var count = self.conn.try_read_into(self._read_buffer)
        if count == 0:
            receive_eof(self.protocol)
            raise Error("EOF: unexpected transport closure")
        if count > 0 and not self.protocol.get_discard_sent():
            self.protocol.reader.feed_span(self._read_buffer[:count])

    def _retry(mut self, mut attempts: Int) raises -> Bool:
        self.abort()
        if self.protocol.get_close_rcvd() or self.protocol.get_close_sent() or self.protocol.get_handshake_exc():
            return False
        while attempts < self.reconnect_attempts:
            self._delay(attempts)
            attempts += 1
            try:
                self._open_once()
                return True
            except error:
                if attempts == self.reconnect_attempts or self.protocol.get_handshake_exc():
                    raise error
        return False

    def recv(mut self) raises -> Bytes:
        var attempts = 0
        var deadline = now_ms() + self.timeout_ms
        while True:
            var result = self._next_message()
            if result:
                return result.take()
            if self.conn.is_closed():
                raise Error("EOF: WebSocket closed")
            try:
                if now_ms() >= deadline:
                    raise Error("Receive timeout")
                if not self.conn.pending_plaintext():
                    self.conn.wait(self.conn.read_wait() == 4, deadline)
                self._read_available()
            except error:
                if not self._retry(attempts):
                    raise error
                deadline = now_ms() + self.timeout_ms

    def recv_text(mut self) raises -> String:
        var data = self.recv()
        if self.last_message_opcode != OpCode.OP_TEXT:
            raise Error("Expected a text message")
        return String(from_utf8=data[:])

    def close(mut self, code: Int = 1000, reason: String = "") raises:
        if self.conn.is_closed():
            return
        var deadline = now_ms() + self.close_timeout_ms
        try:
            if self.protocol.get_state() == OPEN:
                send_close(self.protocol, code, reason)
            _ = self.conn.write(self.protocol.data_to_send(), max(1, deadline-now_ms()))
            while not self.protocol.get_discard_sent() and now_ms() < deadline:
                var frame = parse_buffer(self.protocol, emit=False)
                if self.protocol.writes:
                    _ = self.conn.write(self.protocol.data_to_send(), max(1, deadline-now_ms()))
                if not frame and not self.protocol.get_discard_sent():
                    compact_input(self.protocol)
                    var buffer = Bytes()
                    if self.conn.read(buffer, max(1, deadline-now_ms())) == 0:
                        receive_eof(self.protocol)
                        break
                    MessageStream.feed(self.protocol, buffer)
            if self.conn.has_tls() and now_ms() < deadline:
                self.conn.finish(deadline)
        finally:
            # Closing is bounded even if the peer never answers our Close frame.
            self.abort()

    def abort(mut self):
        self.conn.close()
        self.protocol.set_state(CLOSED)
        if self._opened:
            self._opened = False
            if self.on_close:
                var received = self.protocol.get_close_rcvd()
                self.on_close.value()(Int(received.value().code) if received else 1006,
                                      received.value().reason if received else "")


def connect(uri: String) raises -> Client:
    return Client(uri)


@fieldwise_init
struct ClientSession[origin: MutOrigin](ImplicitlyCopyable):
    # A tracked borrow keeps the owning Client alive for the whole with block.
    var pointer: Pointer[mut=True, Client, Self.origin]
    def send_text(self, message: String, fin: Bool = True) raises:
        self.pointer[].send_text(message, fin)
    def send_binary(self, message: Bytes, fin: Bool = True) raises:
        self.pointer[].send_binary(message, fin)
    def subprotocol(self) -> String:
        return self.pointer[].subprotocol()

    def send_text_bytes(self, message: Bytes, fin: Bool = True) raises:
        self.pointer[].send_text_bytes(message, fin)

    def send_continuation(self, message: Bytes, fin: Bool = False) raises:
        self.pointer[].send_continuation(message, fin)
    def ping(self, data: Bytes = Bytes()) raises:
        self.pointer[].ping(data)
    def recv(self) raises -> Bytes:
        return self.pointer[].recv()
    def recv_text(self) raises -> String:
        return self.pointer[].recv_text()
    def close(self, code: Int = 1000, reason: String = "") raises:
        self.pointer[].close(code, reason)
