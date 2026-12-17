"""A callback client with a dedicated I/O thread and a bounded command mailbox."""
from std.ffi import external_call
from std.memory import ArcPointer, OwnedPointer
from std.runtime import initialize_runtime
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.client import Client
from mojolt.websockets.transport import Poller
from mojolt.websockets.treading.budget import QueueBudget, DEFAULT_QUEUE_BYTES
from mojolt.websockets.treading.task_queue import (
    WorkerControl, WorkerMailbox, ConnectionId, Task, TASK_TEXT, TASK_BINARY, TASK_CLOSE,
)
from mojolt.websockets.treading.thread import Thread, ThreadContext
from mojolt.websockets.utils.bytes import str_to_bytes

comptime _CONTINUATION = 4
comptime _PING = 5


@fieldwise_init
struct AsyncHandle(Copyable, Movable):
    """Submit commands from any thread, including the message callback."""
    var mailbox: WorkerMailbox

    def _send(self, kind: Int, var payload: Bytes, code: Int, reason: String = "") raises -> Bool:
        return self.mailbox.submit(Task(ConnectionId(0, 0, 0), kind, payload^, code, reason))

    def send_text(self, text: String, fin: Bool = True) raises -> Bool:
        return self._send(TASK_TEXT, str_to_bytes(text), Int(fin))

    def send_text_bytes(self, var data: Bytes, fin: Bool = True) raises -> Bool:
        return self._send(TASK_TEXT, data^, Int(fin))

    def send_binary(self, var data: Bytes, fin: Bool = True) raises -> Bool:
        return self._send(TASK_BINARY, data^, Int(fin))

    def send_continuation(self, var data: Bytes, fin: Bool = True) raises -> Bool:
        return self._send(_CONTINUATION, data^, Int(fin))

    def ping(self, var data: Bytes = Bytes()) raises -> Bool:
        return self._send(_PING, data^, 0)

    def close(self, code: Int = 1000, reason: String = "") raises -> Bool:
        return self._send(TASK_CLOSE, Bytes(), code, reason)

    def stop(self) raises:
        self.mailbox.request_stop()


comptime AsyncMessage = def(handle: AsyncHandle, data: Bytes, is_text: Bool) raises thin -> None


@fieldwise_init
struct _ClientLoop(Movable):
    var client: Client
    var handle: AsyncHandle
    var on_message: AsyncMessage

    def _commands(mut self, mut batch: List[Task]) raises -> Bool:
        if self.handle.mailbox.take_batch(batch):
            self.client.close()
            return False
        for i in range(len(batch)):
            ref task = batch[i]
            if task.kind == TASK_CLOSE:
                self.client.close(task.code, task.reason)
                return False
            if task.kind == TASK_TEXT:
                self.client.send_text_bytes(task.payload, Bool(task.code))
            elif task.kind == TASK_BINARY:
                self.client.send_binary(task.payload, Bool(task.code))
            elif task.kind == _CONTINUATION:
                self.client.send_continuation(task.payload, Bool(task.code))
            elif task.kind == _PING:
                self.client.ping(task.payload)
        batch.clear()
        return True

    def run(mut self) raises:
        self.client.open()
        var poller = Poller()
        poller.watch(1, self.handle.mailbox.descriptor(), 1)
        poller.watch(1, self.client.conn.fd, 2)
        var batch = List[Task]()
        var attempts = 0
        while True:
            for _ in range(64):
                var message = self.client._next_message()
                if not message:
                    break
                self.on_message(self.handle, message.value(), self.client.last_message_opcode == 1)
                attempts = 0
            var buffered = self.client.conn.pending_plaintext() > 0
            var pending = self.client.protocol.reader.offset > 0
            var count = poller.wait(0 if buffered or pending else -1)
            var readable = buffered
            for i in range(count):
                if poller.ids[i] == 1:
                    if not self._commands(batch):
                        return
                else:
                    readable = True
            if readable and not pending:
                try:
                    self.client._read_available()
                except error:
                    if not self.client._retry(attempts):
                        raise error
                    poller.watch(1, self.client.conn.fd, 2)
                poller.watch_mask(3, self.client.conn.fd, 2, self.client.conn.interest())


def _run_client(raw: ThreadContext) abi("C") -> ThreadContext:
    initialize_runtime()
    var context = raw.value().unsafe_bitcast[_ClientLoop]()
    var failure = String()
    try:
        context[].run()
    except error:
        if not context[].client.protocol.get_close_rcvd():
            failure = String(error)
    context[].client.abort()
    try:
        context[].handle.mailbox.finish(failure)
    except:
        external_call["abort", NoneType]()
    return None


struct AsyncClient(Movable):
    """Start once, retain the owner, and join to surface background errors."""
    var _context: OwnedPointer[_ClientLoop]
    var _handle: AsyncHandle
    var _thread: Thread
    var _started: Bool

    def __init__(out self, var client: Client, on_message: AsyncMessage, *,
                 capacity: Int = 1024, max_queue_bytes: Int = DEFAULT_QUEUE_BYTES) raises:
        if max_queue_bytes < 1 or not client.conn.is_closed():
            raise Error("Expected an unopened client and a positive queue limit")
        var mailbox = WorkerMailbox(ArcPointer(WorkerControl(capacity, client.protocol.max_size, QueueBudget(max_queue_bytes))))
        self._handle = AsyncHandle(mailbox^)
        self._context = OwnedPointer(_ClientLoop(client^, self._handle.copy(), on_message))
        self._thread = Thread()
        self._started = False

    def start(mut self) raises -> AsyncHandle:
        if self._started:
            raise Error("AsyncClient was already started")
        var raw = self._context.ptr().unsafe_bitcast[UInt8]().unsafe_origin_cast[MutUntrackedOrigin]()
        self._thread.start(_run_client, raw)
        self._started = True
        return self._handle.copy()

    def join(mut self) raises:
        _ = self._thread.join()
        var status = self._handle.mailbox.snapshot()
        if status[0] == 3:
            raise Error(status[2])

    def __deinit__(deinit self):
        if self._thread.joinable():
            try:
                self._handle.stop()
                _ = self._thread.join()
            except:
                external_call["abort", NoneType]()
