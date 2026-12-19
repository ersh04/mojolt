"""RFC 6455 frame encoding and incremental decoding.

A TCP read can contain half a header, several frames, or any combination.
Parsing returns None without consuming input when a complete frame is absent.
Header validity and declared length are checked before waiting for payload
bytes, so an invalid large frame cannot force a large allocation.
"""

# This code is taken from a publicly available repository distributed under the terms of the MIT license:
# https://github.com/msaelices/mojo-websockets/blob/main/LICENSE
# WebSocket frame definitions, opcodes, and close codes

from mojolt.websockets.aliases import (
    CPointer,
    Bytes,
    DEFAULT_MAX_REQUEST_BODY_SIZE,
)
from mojolt.websockets.utils.bytes import bytes_to_str
from std.bit import byte_swap
from std.collections import Dict, Optional, Span
from std.collections.string import StringSpan
from std.memory import Pointer, bitcast, unsafe_memcmp
from std.sys.info import is_big_endian

from mojolt.websockets.streams import StreamReader, Streamable
from mojolt.websockets.utils.string import Bytes, ByteWriter
from mojolt.websockets.utils.bytes import (
    pack,
    unpack,
    int_as_bytes,
    int_from_bytes,
    gen_mask,
)


# Opcodes for WebSocket frames
struct OpCode(Copyable, Movable):
    """
    Opcodes for WebSocket frames.
    """

    comptime OP_CONT = 0x00
    comptime OP_TEXT = 0x01
    comptime OP_BINARY = 0x02
    comptime OP_CLOSE = 0x08
    comptime OP_PING = 0x09
    comptime OP_PONG = 0x0A


comptime DATA_OPCODES = (
    OpCode.OP_CONT,
    OpCode.OP_TEXT,
    OpCode.OP_BINARY,
)

comptime CTRL_OPCODES = (
    OpCode.OP_CLOSE,
    OpCode.OP_PING,
    OpCode.OP_PONG,
)


# Close codes
struct CloseCode(Copyable, Movable):
    """
    Close codes for WebSocket close frames.
    """

    comptime CLOSE_CODE_NORMAL_CLOSURE = 1000
    comptime CLOSE_CODE_GOING_AWAY = 1001
    comptime CLOSE_CODE_PROTOCOL_ERROR = 1002
    comptime CLOSE_CODE_UNSUPPORTED_DATA = 1003
    # 1004 is reserved
    comptime CLOSE_CODE_NO_STATUS_RCVD = 1005
    comptime CLOSE_CODE_ABNORMAL_CLOSURE = 1006
    comptime CLOSE_CODE_INVALID_DATA = 1007
    comptime CLOSE_CODE_POLICY_VIOLATION = 1008
    comptime CLOSE_CODE_MESSAGE_TOO_BIG = 1009
    comptime CLOSE_CODE_MANDATORY_EXTENSION = 1010
    comptime CLOSE_CODE_INTERNAL_ERROR = 1011
    comptime CLOSE_CODE_SERVICE_RESTART = 1012
    comptime CLOSE_CODE_TRY_AGAIN_LATER = 1013
    comptime CLOSE_CODE_BAD_GATEWAY = 1014
    comptime CLOSE_CODE_TLS_HANDSHAKE = 1015


# Close code that are allowed in a close frame.
comptime EXTERNAL_CLOSE_CODES = (
    CloseCode.CLOSE_CODE_NORMAL_CLOSURE,
    CloseCode.CLOSE_CODE_GOING_AWAY,
    CloseCode.CLOSE_CODE_PROTOCOL_ERROR,
    CloseCode.CLOSE_CODE_UNSUPPORTED_DATA,
    CloseCode.CLOSE_CODE_INVALID_DATA,
    CloseCode.CLOSE_CODE_POLICY_VIOLATION,
    CloseCode.CLOSE_CODE_MESSAGE_TOO_BIG,
    CloseCode.CLOSE_CODE_MANDATORY_EXTENSION,
    CloseCode.CLOSE_CODE_INTERNAL_ERROR,
    CloseCode.CLOSE_CODE_SERVICE_RESTART,
    CloseCode.CLOSE_CODE_TRY_AGAIN_LATER,
    CloseCode.CLOSE_CODE_BAD_GATEWAY,
)

# OK codes in a closed frame.
comptime OK_CLOSE_CODES = (
    CloseCode.CLOSE_CODE_NORMAL_CLOSURE,
    CloseCode.CLOSE_CODE_GOING_AWAY,
    CloseCode.CLOSE_CODE_NO_STATUS_RCVD,
)

# RFC 6455 control frames use a short header and cannot be fragmented.
comptime SHORT_HEADER_BYTES = 2
comptime MAX_CONTROL_PAYLOAD = 125
comptime CLOSE_CODE_BYTES = 2
comptime MAX_CLOSE_REASON_BYTES = MAX_CONTROL_PAYLOAD - CLOSE_CODE_BYTES
comptime MAX_SERVER_CLOSE_BYTES = SHORT_HEADER_BYTES + MAX_CONTROL_PAYLOAD

comptime MAX_FRAME_OVERHEAD = 14  # FIN bit and opcode (1 byte) + length (1 or 3 or 9 bytes) + mask (4 bytes)


@inline(.always)
def get_op_code_name(code: Int) raises -> String:
    var name: String
    if code == OpCode.OP_CONT:
        name = "CONT"
    elif code == OpCode.OP_TEXT:
        name = "TEXT"
    elif code == OpCode.OP_BINARY:
        name = "BINARY"
    elif code == OpCode.OP_CLOSE:
        name = "CLOSE"
    elif code == OpCode.OP_PING:
        name = "PING"
    elif code == OpCode.OP_PONG:
        name = "PONG"
    else:
        name = "UNKNOWN"
    return name


@inline(.always)
def get_close_code_name(code: UInt16) raises -> String:
    var name: String
    if code == CloseCode.CLOSE_CODE_NORMAL_CLOSURE:
        name = "NORMAL_CLOSURE"
    elif code == CloseCode.CLOSE_CODE_GOING_AWAY:
        name = "GOING_AWAY"
    elif code == CloseCode.CLOSE_CODE_PROTOCOL_ERROR:
        name = "PROTOCOL_ERROR"
    elif code == CloseCode.CLOSE_CODE_UNSUPPORTED_DATA:
        name = "UNSUPPORTED_DATA"
    elif code == CloseCode.CLOSE_CODE_NO_STATUS_RCVD:
        name = "NO_STATUS_RCVD"
    elif code == CloseCode.CLOSE_CODE_ABNORMAL_CLOSURE:
        name = "ABNORMAL_CLOSURE"
    elif code == CloseCode.CLOSE_CODE_INVALID_DATA:
        name = "INVALID_DATA"
    elif code == CloseCode.CLOSE_CODE_POLICY_VIOLATION:
        name = "POLICY_VIOLATION"
    elif code == CloseCode.CLOSE_CODE_MESSAGE_TOO_BIG:
        name = "MESSAGE_TOO_BIG"
    elif code == CloseCode.CLOSE_CODE_MANDATORY_EXTENSION:
        name = "MANDATORY_EXTENSION"
    elif code == CloseCode.CLOSE_CODE_INTERNAL_ERROR:
        name = "INTERNAL_ERROR"
    elif code == CloseCode.CLOSE_CODE_SERVICE_RESTART:
        name = "SERVICE_RESTART"
    elif code == CloseCode.CLOSE_CODE_TRY_AGAIN_LATER:
        name = "TRY_AGAIN_LATER"
    elif code == CloseCode.CLOSE_CODE_BAD_GATEWAY:
        name = "BAD_GATEWAY"
    elif code == CloseCode.CLOSE_CODE_TLS_HANDSHAKE:
        name = "TLS_HANDSHAKE"
    else:
        name = "UNKNOWN"
    return name


@inline(.always)
def get_close_code_explanation(code: UInt16) raises -> String:
    var explanation: String
    if code == CloseCode.CLOSE_CODE_NORMAL_CLOSURE:
        explanation = "OK"
    elif code == CloseCode.CLOSE_CODE_GOING_AWAY:
        explanation = "going away"
    elif code == CloseCode.CLOSE_CODE_PROTOCOL_ERROR:
        explanation = "protocol error"
    elif code == CloseCode.CLOSE_CODE_UNSUPPORTED_DATA:
        explanation = "unsupported data"
    elif code == CloseCode.CLOSE_CODE_NO_STATUS_RCVD:
        explanation = "no status received [internal]"
    elif code == CloseCode.CLOSE_CODE_ABNORMAL_CLOSURE:
        explanation = "abnormal closure [internal]"
    elif code == CloseCode.CLOSE_CODE_INVALID_DATA:
        explanation = "invalid frame payload data"
    elif code == CloseCode.CLOSE_CODE_POLICY_VIOLATION:
        explanation = "policy violation"
    elif code == CloseCode.CLOSE_CODE_MESSAGE_TOO_BIG:
        explanation = "message too big"
    elif code == CloseCode.CLOSE_CODE_MANDATORY_EXTENSION:
        explanation = "mandatory extension"
    elif code == CloseCode.CLOSE_CODE_INTERNAL_ERROR:
        explanation = "internal error"
    elif code == CloseCode.CLOSE_CODE_SERVICE_RESTART:
        explanation = "service restart"
    elif code == CloseCode.CLOSE_CODE_TRY_AGAIN_LATER:
        explanation = "try again later"
    elif code == CloseCode.CLOSE_CODE_BAD_GATEWAY:
        explanation = "bad gateway"
    elif code == CloseCode.CLOSE_CODE_TLS_HANDSHAKE:
        explanation = "TLS handshake failure [internal]"
    else:
        explanation = "unknown"
    return explanation


def _mask_in_place(data: Pointer[mut=True, Byte, _], length: Int, mask: Span[Byte, _]) raises:
    # Validate the key before reading it or modifying the input buffer.
    if len(mask) != 4:
        raise Error("A WebSocket mask must contain four bytes")
    var index = 0
    if length >= 16:
        var key = SIMD[DType.uint8, 16](
            mask[0], mask[1], mask[2], mask[3],
            mask[0], mask[1], mask[2], mask[3],
            mask[0], mask[1], mask[2], mask[3],
            mask[0], mask[1], mask[2], mask[3],
        )
        # Unaligned access is supported; the final block stays within the buffer.
        while index <= length - 16:
            var block = data.unsafe_offset(index)
            block.unsafe_store(block.unsafe_load[width=16]() ^ key)
            index += 16
    while index < length:
        ref tail = data.unsafe_offset(index)[]
        tail ^= mask[index & 3]
        index += 1


def _mask_with_key(data: Pointer[mut=True, Byte, _], length: Int, mask: SIMD[DType.uint8, 4]):
    # A copied key allows disjoint header and payload slices of one buffer.
    var index = 0
    if length >= 16:
        var key = SIMD[DType.uint8, 16](
            mask[0], mask[1], mask[2], mask[3],
            mask[0], mask[1], mask[2], mask[3],
            mask[0], mask[1], mask[2], mask[3],
            mask[0], mask[1], mask[2], mask[3],
        )
        # Unaligned access is supported; the final block stays within the buffer.
        while index <= length - 16:
            var block = data.unsafe_offset(index)
            block.unsafe_store(block.unsafe_load[width=16]() ^ key)
            index += 16
    while index < length:
        ref tail = data.unsafe_offset(index)[]
        tail ^= mask[index & 3]
        index += 1


def apply_mask(data: Bytes, mask: Bytes) raises -> Bytes:
    # Preserve the public input; internal frame processing masks its owned buffer in place.
    var result = data.copy()
    _mask_in_place(result.unsafe_ptr(), len(result), mask[:])
    return result^


struct Frame(Copyable, Equatable, Movable, Writable):
    var opcode: Int
    var data: Bytes
    var fin: Bool
    var rsv1: Bool
    var rsv2: Bool
    var rsv3: Bool

    def __init__(
        out self,
        opcode: Int,
        data: Bytes,
        fin: Bool = True,
        rsv1: Bool = False,
        rsv2: Bool = False,
        rsv3: Bool = False,
    ):
        self.opcode = opcode
        self.data = data.copy()
        self.fin = fin
        self.rsv1 = rsv1
        self.rsv2 = rsv2
        self.rsv3 = rsv3

    def __eq__(self, other: Self) -> Bool:
        return (
            self.opcode == other.opcode
            and self.data == other.data
            and self.fin == other.fin
            and self.rsv1 == other.rsv1
            and self.rsv2 == other.rsv2
            and self.rsv3 == other.rsv3
        )

    def __ne__(self, other: Self) -> Bool:
        return not self == other

    def __str__(self) -> String:
        return String(self)

    def write_to[W: Writer](self, mut writer: W):
        writer.write(
            "Frame(opcode=",
            self.opcode,
            ", bytes=",
            len(self.data),
            ", fin=",
            self.fin,
            ")",
        )

    def write_repr_to[W: Writer](self, mut writer: W):
        self.write_to(writer)

    def _data_as_text(self) -> String:
        return bytes_to_str(self.data)

    def _data_as_binary(self) -> String:
        var result = String()
        for value in self.data:
            result.write(hex(value), " ")
        return result

    def check(self, compression: Bool = False) raises:
        # Check RFC 6455 constraints before writing a frame or delivering it to the application
        if (self.rsv1 and (not compression or self.opcode not in (1, 2))) or self.rsv2 or self.rsv3:
            raise Error("ProtocolError: reserved bits must be zero")
        if self.opcode not in DATA_OPCODES and self.opcode not in CTRL_OPCODES:
            raise Error("ProtocolError: invalid opcode")
        if self.opcode in CTRL_OPCODES:
            if len(self.data) > MAX_CONTROL_PAYLOAD or not self.fin:
                raise Error("ProtocolError: invalid control frame")

    def is_data(self) -> Bool:
        return self.opcode in DATA_OPCODES

    def serialize[
        gen_mask_func: def() thin -> Bytes = gen_mask
    ](self, *, mask: Bool, compression: Bool = False) raises -> Bytes:
        self.check(compression)
        var length = len(self.data)
        var output = Bytes(capacity=length + MAX_FRAME_OVERHEAD)
        Frame.append_header(output, self.opcode, length, self.fin, mask, self.rsv1)
        # Mask the output buffer directly without an intermediate payload copy.
        if mask:
            var key = gen_mask_func()
            if len(key) != 4:
                raise Error("A WebSocket mask must contain four bytes")
            output.extend(key[:])
            var offset = len(output)
            output.extend(self.data[:])
            _mask_in_place(output.unsafe_ptr().unsafe_offset(offset), length, key[:])
        else:
            output.extend(self.data[:])
        return output^

    @staticmethod
    def header_size(length: Int) -> Int:
        return SHORT_HEADER_BYTES if length < 126 else (4 if length < 65536 else 10)

    @staticmethod
    def append_header(mut output: Bytes, opcode: Int, length: Int, fin: Bool = True,
                      mask: Bool = False, rsv1: Bool = False):
        output.append(Byte(opcode | (128 if fin else 0) | (64 if rsv1 else 0)))
        var second = 128 if mask else 0
        if length < 126:
            output.append(Byte(second | length))
        elif length < 65536:
            output.append(Byte(second | 126))
            output.append(Byte(length >> 8))
            output.append(Byte(length & 255))
        else:
            output.append(Byte(second | 127))
            for shift in range(56, -1, -8):
                output.append(Byte((length >> shift) & 255))

    @staticmethod
    def parse(stream_ptr: Pointer[mut=True, StreamReader, _], *, mask: Bool,
              max_size: Int = DEFAULT_MAX_REQUEST_BODY_SIZE, compression: Bool = False,
              continuation: Int = -1) raises -> Optional[Frame]:
        var frame = Frame(OpCode.OP_BINARY, Bytes())
        if Frame.parse_into(stream_ptr[], frame, mask, max_size, compression, continuation):
            return frame^
        return None

    @staticmethod
    def parse[T: Streamable](stream_ptr: Pointer[mut=True, T, _], *, mask: Bool,
              max_size: Int = DEFAULT_MAX_REQUEST_BODY_SIZE, compression: Bool = False,
              continuation: Int = -1) raises -> Optional[Frame]:
        """Support custom streams that expose only the read_exact interface."""
        ref stream = stream_ptr[]
        var start = stream.position()
        var header = stream.read_exact(2)
        if not header:
            return None
        var input = header.take()
        var length = Frame._payload_size(input[:], mask, max_size, compression, continuation)
        if length < 0:
            var extended = stream.read_exact(2 if input[1] & 127 == 126 else 8)
            if not extended:
                stream.restore(start)
                return None
            input.extend(extended.value()[:])
            length = Frame._payload_size(input[:], mask, max_size, compression, continuation)
        var key = Bytes()
        if mask:
            var optional = stream.read_exact(4)
            if not optional:
                stream.restore(start)
                return None
            key = optional.take()
        var payload = stream.read_exact(length)
        if not payload:
            stream.restore(start)
            return None
        var result = Frame(Int(input[0]) & 15, Bytes(), input[0] & 128 != 0, input[0] & 64 != 0)
        result.data = payload.take()
        if mask:
            _mask_in_place(result.data.unsafe_ptr(), length, key[:])
        return result^

    @staticmethod
    def _payload_size(input: Span[Byte, _], mask: Bool, max_size: Int,
                      compression: Bool, continuation: Int) raises -> Int:
        """Validate a header and return -1 for an incomplete extended length."""
        var head1 = Int(input[0])
        var head2 = Int(input[1])
        var offset = 2
        # The receiver knows its role: client frames must be masked, server
        # frames must not. Checking this before payload parsing avoids ambiguity.
        if ((head2 & 128) != 0) != mask:
            raise Error("ProtocolError: incorrect masking")
        # Reject unsupported extensions and control-frame violations immediately,
        # even if a malicious peer never sends the declared payload.
        var opcode = head1 & 15
        if head1 & 48 != 0 or (head1 & 64 != 0 and (not compression or opcode not in (1, 2))) or (opcode not in DATA_OPCODES and opcode not in CTRL_OPCODES):
            raise Error("ProtocolError: invalid frame header")
        if opcode in DATA_OPCODES and continuation >= 0 and Int(opcode == 0) != continuation:
            raise Error("ProtocolError: invalid fragmentation")
        var length = head2 & 127
        if opcode in CTRL_OPCODES and (length > MAX_CONTROL_PAYLOAD or head1 & 128 == 0):
            raise Error("ProtocolError: invalid control frame")
        if length >= 126:
            var width = 2 if length == 126 else 8
            if len(input) < offset + width:
                return -1
            var value = UInt64(0)
            for byte in input[offset:offset + width]:
                value = (value << 8) | UInt64(byte)
            if value & (UInt64(1) << 63) != 0:
                raise Error("ProtocolError: payload length exceeds 63 bits")
            # Canonical encoding is a protocol rule, independent of size policy.
            if (width == 2 and value < 126) or (width == 8 and value < 65536):
                raise Error("ProtocolError: non-minimal payload length")
            if value > UInt64(max(0, max_size)):
                raise Error("PayloadTooBig")
            length = Int(value)
        if opcode in DATA_OPCODES and length > max_size:
            raise Error("PayloadTooBig")
        return length

    @staticmethod
    def parse_into(mut stream: StreamReader, mut frame: Frame, mask: Bool,
                   max_size: Int, compression: Bool, continuation: Int) raises -> Bool:
        """Commit the cursor only after the entire frame is available."""
        var input = stream.buffer[stream.offset:]
        if len(input) < 2:
            return stream.incomplete()
        var length = Frame._payload_size(input, mask, max_size, compression, continuation)
        if length < 0:
            return stream.incomplete()
        var offset = Frame.header_size(length) + (4 if mask else 0)
        if len(input) - offset < length:
            return stream.incomplete()
        var head1 = Int(input[0])
        frame.opcode = head1 & 15
        frame.fin = head1 & 128 != 0
        frame.rsv1 = head1 & 64 != 0
        frame.rsv2 = False
        frame.rsv3 = False
        if not frame.fin and frame.data.capacity() > max(1024, 2 * length):
            frame.data = Bytes()
        frame.data.clear()
        frame.data.extend(input[offset:offset + length])
        if mask:
            _mask_in_place(frame.data.unsafe_ptr(), length, input[offset - 4:offset])
        stream.offset += offset + length
        return True

    @staticmethod
    def _decode_short_binary(mut buffer: Bytes, start: Int, end: Int, max_size: Int) raises -> Int:
        """Decode one complete short binary frame, returning zero for the general parser."""
        var input = buffer[start:end]
        if len(input) < 6 or input[0] != (128 | OpCode.OP_BINARY):
            return 0
        var second = Int(input[1])
        if second < 128 or second & 127 >= 126:
            return 0
        var length = Frame._payload_size(input, True, max_size, False, 0)
        if len(input) < 6 + length:
            return 0
        var mask = SIMD[DType.uint8, 4](input[2], input[3], input[4], input[5])
        _mask_with_key(buffer.unsafe_ptr().unsafe_offset(start + 6), length, mask)
        return 6 + length


@fieldwise_init
struct Close(Copyable, Movable, Writable):
    var code: UInt16
    var reason: String

    def __str__(self) -> String:
        return String(self)

    def write_to[W: Writer](self, mut writer: W):
        writer.write(self.code, " ", self.reason)

    @staticmethod
    def parse(data: Bytes) raises -> Close:
        if len(data) == 0:
            return Close(UInt16(CloseCode.CLOSE_CODE_NO_STATUS_RCVD), "")
        if len(data) == 1:
            raise Error("ProtocolError: close frame too short")
        var code = UInt16(data[0]) * 256 + UInt16(data[1])
        var reason: String
        try:
            reason = String(from_utf8=data[2:])
        except:
            raise Error("InvalidUTF8")
        var close = Close(UInt16(code), reason)
        close.check()
        return close^

    def serialize(self) raises -> Bytes:
        self.check()
        var result = int_as_bytes[DType.uint16, True](self.code)
        result.extend(self.reason.as_bytes())
        return result^

    def check(self) raises:
        var code = Int(self.code)
        if code not in EXTERNAL_CLOSE_CODES and not (3000 <= code < 5000):
            raise Error("ProtocolError: invalid status code")
        if self.reason.byte_length() > MAX_CLOSE_REASON_BYTES:
            raise Error("ProtocolError: close reason is too long")
