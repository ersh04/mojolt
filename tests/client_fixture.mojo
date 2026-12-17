from std.sys import argv
from std.testing import assert_equal
from mojolt.websockets.sync.client import Client
from mojolt.websockets.utils.bytes import str_to_bytes


def main() raises:
    var args = argv()
    if len(args) > 2:
        with Client(args[1], reconnect_attempts=2, reconnect_delay_ms=10, timeout_ms=1000, close_timeout_ms=300) as client:
            assert_equal(client.recv_text(), "before")
            assert_equal(client.recv_text(), "after")
            assert_equal(client.recv_text(), "last")
        print("reconnected", flush=True)
        return
    with Client(args[1], timeout_ms=1000, close_timeout_ms=300) as client:
        client.send_text("Привет 🌍")
        assert_equal(client.recv_text(), "Привет 🌍")
        var binary = str_to_bytes("A")
        binary.append(0)
        client.send_binary(binary)
        assert_equal(client.recv(), binary)
    print("client ok")
