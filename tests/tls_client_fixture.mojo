"""Exercise the TLS client independently of the Mojo server transport."""
from std.sys import argv
from std.testing import assert_equal
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.client import Client
from mojolt.websockets.tls import TLSClientConfig, tls_available


def main() raises:
    var args = argv()
    if args[1] == "available":
        print(Int(tls_available()))
        return
    var ca = String(args[2]) if len(args) > 2 and args[2] != "-" else ""
    var minimum = Int(String(args[3])) if len(args) > 3 else 12
    var maximum = Int(String(args[4])) if len(args) > 4 else 13
    var cert = String(args[5]) if len(args) > 5 else ""
    var key = String(args[6]) if len(args) > 6 else ""
    var config = TLSClientConfig(ca, certificate=cert, private_key=key, minimum_version=minimum, maximum_version=maximum)
    with Client(args[1], tls=config^, timeout_ms=3000, tls_handshake_timeout_ms=500, close_timeout_ms=500) as client:
        client.send_text("Привет 🌍")
        assert_equal(client.recv_text(), "Привет 🌍")
        for size in [0, 1, 125, 126, 65535, 65536, 200000]:
            var payload = Bytes(length=size, fill=42)
            if size > 1:
                payload[0] = 0
                payload[size - 1] = 255
            client.send_binary(payload)
            assert_equal(client.recv(), payload)
    print("TLS client ok")
