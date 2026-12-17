"""A transport-independent, ordered message stream for either WebSocket role."""
from std.collections import Optional
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.frames import Frame, OpCode
from mojolt.websockets.protocol import Protocol
from mojolt.websockets.protocol.base import compact_input, parse_buffer


struct MessageStream(Copyable, Movable):
    """Assemble data fragments and expose each control frame at its wire position.

    Feed input, then pull until None. Dispatch each event and drain generated
    output before pulling again. A later Close cannot invalidate an earlier reply.
    """
    var partial: Bytes
    var opcode: Int

    def __init__(out self):
        self.partial = Bytes()
        self.opcode = OpCode.OP_BINARY

    @staticmethod
    def feed[T: Protocol](mut protocol: T, data: Bytes) raises:
        if not protocol.get_discard_sent():
            protocol.get_reader_ptr()[].feed_data(data)

    def pull[T: Protocol](mut self, mut protocol: T) raises -> Optional[Frame]:
        while True:
            var incoming = parse_buffer(protocol, emit=False)
            if not incoming:
                compact_input(protocol)
                if protocol.get_discard_sent():
                    self.partial = Bytes()
                return None
            var frame = incoming.take()
            if not frame.is_data():
                if frame.opcode == OpCode.OP_CLOSE:
                    self.partial = Bytes()
                return frame^
            if frame.opcode != OpCode.OP_CONT:
                self.opcode = frame.opcode
                if frame.fin:
                    return frame^
                swap(self.partial, frame.data)
            else:
                self.partial.extend(frame.data[:])
                if frame.fin:
                    frame.opcode = self.opcode
                    frame.data = self.partial^
                    self.partial = Bytes()
                    return frame^
