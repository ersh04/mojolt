"""Validate subprotocols and negotiate compression without context takeover."""
from std.collections import Dict
from std.ffi import external_call
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.frames import Frame, OpCode

comptime DEFLATE = "permessage-deflate; server_no_context_takeover; client_no_context_takeover"


def is_token(value: String) -> Bool:
    for byte in value.as_bytes():
        var n = Int(byte)
        if not (48 <= n <= 57 or 65 <= n <= 90 or 97 <= n <= 122 or n in (33,35,36,37,38,39,42,43,45,46,94,95,96,124,126)):
            return False
    return Bool(value)


def protocol_list(value: String) raises -> List[String]:
    var result = List[String]()
    var seen = Dict[String, Bool]()
    for part in value.split(","):
        var name = String(part).strip()
        var token = String(name)
        if not is_token(token) or token in seen:
            raise Error("InvalidHeader: invalid or duplicate subprotocol")
        seen[token] = True
        result.append(token)
    if not result:
        raise Error("InvalidHeader: empty subprotocol")
    return result^


def supports_deflate(value: String, response: Bool) raises -> Bool:
    var supported = False
    for offer in value.split(","):
        var parts = offer.split(";")
        if not parts or not is_token(String(parts[0].strip())):
            raise Error("InvalidHeader: extension token")
        var compatible = parts[0].strip() == "permessage-deflate"
        var client_reset = False
        var server_reset = False
        for i in range(1, len(parts)):
            var param = String(parts[i].strip())
            var pair = param.split("=")
            if not pair or len(pair) > 2 or not is_token(String(pair[0].strip())):
                raise Error("InvalidHeader: extension parameter")
            if len(pair) == 2:
                var val = String(pair[1].strip())
                if val.startswith('"') and val.endswith('"') and val.byte_length() >= 2:
                    var unquoted = String(val[byte=1:val.byte_length()-1])
                    val = unquoted^
                if not is_token(val):
                    raise Error("InvalidHeader: extension value")
            if param == "client_no_context_takeover" and not client_reset:
                client_reset = True
            elif param == "server_no_context_takeover" and not server_reset:
                server_reset = True
            elif not response and param in ("client_max_window_bits", "client_max_window_bits=15", "server_max_window_bits=15"):
                pass
            else:
                compatible = False
        if response and (supported or not compatible or not server_reset):
            raise Error("InvalidHeader: unsupported extension response")
        supported = supported or compatible
    return supported


struct Negotiation(Copyable, Movable):
    var protocols: List[String]
    var selected: String
    var compression: Bool
    var active: Bool
    var fragmented: Bool
    var compressed: Bytes

    def __init__(out self, protocols: List[String] = List[String](), compression: Bool = False):
        self.protocols = protocols.copy()
        self.selected = ""
        self.compression = compression
        self.active = False
        self.fragmented = False
        self.compressed = Bytes()

    def offer(self) raises -> String:
        var value = String()
        for token in self.protocols:
            if not is_token(token):
                raise Error("Invalid subprotocol")
            if value:
                value += ", "
            value += token
        if value:
            _ = protocol_list(value)
        return value

    def decode(mut self, mut frame: Frame, limit: Int) raises:
        if not frame.is_data():
            return
        if frame.opcode != OpCode.OP_CONT:
            self.fragmented = frame.rsv1
        if not self.fragmented:
            return
        if len(frame.data) > limit - len(self.compressed):
            raise Error("PayloadTooBig")
        frame.rsv1 = False
        self.compressed.extend(frame.data[:])
        frame.data = Bytes()
        if not frame.fin:
            return
        self.fragmented = False
        var input = self.compressed^
        self.compressed = Bytes()
        var tail: Bytes = [0, 0, 255, 255]
        input.extend(tail[:])
        var maximum = min(limit, 4294967294) + 1
        var capacity = min(maximum, max(256, len(input) * 2))
        while True:
            var output = Bytes(length=capacity, fill=0)
            var size = external_call["ws_inflate", Int](input.unsafe_ptr(), len(input), output.unsafe_ptr(), capacity)
            if size == -2:
                if capacity == maximum:
                    raise Error("PayloadTooBig")
                capacity = min(maximum, capacity * 2)
                continue
            if size < 0:
                raise Error("ProtocolError: invalid compressed message")
            output.resize(size, fill=0)
            frame.data = output^
            return


def compress(data: Bytes) raises -> Bytes:
    var output = Bytes(length=len(data) + len(data) // 8 + 128, fill=0)
    var size = external_call["ws_deflate", Int](data.unsafe_ptr(), len(data), output.unsafe_ptr(), len(output))
    if size < 0:
        raise Error("Compression failed")
    output.resize(size, fill=0)
    return output^
