"""Microbenchmark frame processing, binary echo, UTF-8, and Base64.

Build after python3 scripts/build.py native package:
.venv/bin/mojo build -I build scripts/benchmark_protocol.mojo -Xlinker build/transport.o -Xlinker -lz -o build/benchmark-protocol
Run: ./build/benchmark-protocol
Columns: operation, size, iterations, milliseconds, checksum.
Random key generation and network latency are excluded.
"""

from std.memory import Pointer
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.frames import Frame, OpCode, apply_mask
from mojolt.websockets.streams import StreamReader
from mojolt.websockets.protocol import OPEN
from mojolt.websockets.protocol.server import ServerProtocol
from mojolt.websockets.protocol.base import receive_data, send_binary
from mojolt.websockets.transport import now_ms
from mojolt.websockets.utils.utf8 import UTF8Validator
from mojolt.websockets.utils.bytes import b64decode


def fixed_mask() -> Bytes:
    var result: Bytes = [0x37, 0xFA, 0x21, 0x3D]
    return result^


def main() raises:
    for size in [64, 1024, 65536]:
        var iterations = 1000000 if size == 64 else 200000 if size == 1024 else 5000
        var data = Bytes(length=size, fill=42)
        var key = fixed_mask()
        var frame = Frame(OpCode.OP_BINARY, data)
        var wire = frame.serialize[fixed_mask](mask=True)
        var checksum = 0
        var start = now_ms()
        for _ in range(iterations):
            var result = apply_mask(data, key)
            checksum += Int(result[0])
        print("mask", size, iterations, now_ms() - start, checksum)
        checksum = 0
        start = now_ms()
        for _ in range(iterations):
            var result = frame.serialize[fixed_mask](mask=True)
            checksum += len(result)
        print("serialize", size, iterations, now_ms() - start, checksum)
        checksum = 0
        var reader = StreamReader()
        start = now_ms()
        for _ in range(iterations):
            reader.discard()
            reader.feed_data(wire)
            var result = Frame.parse(Pointer(to=reader), mask=True)
            checksum += Int(result.value().data[0])
        print("parse", size, iterations, now_ms() - start, checksum)
        checksum = 0
        var protocol = ServerProtocol()
        protocol.set_state(OPEN)
        start = now_ms()
        for _ in range(iterations):
            receive_data(protocol, wire)
            var events = protocol.events_received()
            send_binary(protocol, events[0][Frame].data)
            var result = protocol.data_to_send()
            checksum += len(result)
        print("protocol_echo", size, iterations, now_ms() - start, checksum)
        for text_kind in [0, 1]:
            var text = Bytes(String("a" * size).as_bytes()) if text_kind == 0 else Bytes(String("Я" * (size // 2)).as_bytes())
            checksum = 0
            start = now_ms()
            for _ in range(iterations):
                var validator = UTF8Validator()
                validator.feed(text, True)
                checksum += validator.remaining
            print("utf8_ascii" if text_kind == 0 else "utf8_cyrillic", size, iterations, now_ms() - start, checksum)
    var checksum = 0
    var start = now_ms()
    for _ in range(1000000):
        var decoded = b64decode[True]("dGhlIHNhbXBsZSBub25jZQ==")
        checksum += len(decoded)
    print("base64_key", 24, 1000000, now_ms() - start, checksum)
