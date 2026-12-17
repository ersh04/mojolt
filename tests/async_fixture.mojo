from std.sys import argv
from std.testing import assert_equal, assert_true
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.client import Client
from mojolt.websockets.async_client import AsyncClient, AsyncHandle
from mojolt.websockets.utils.bytes import str_to_bytes


def opened(protocol: String):
    print("open", protocol, flush=True)


def closed(code: Int, reason: String):
    print("closed", code, flush=True)


def message(handle: AsyncHandle, data: Bytes, is_text: Bool) raises:
    assert_true(is_text)
    assert_equal(String(from_utf8=data[:]), "HELLO")
    print("received", flush=True)
    assert_true(handle.close())


def main() raises:
    var uri = String(argv()[1])
    var client = Client(uri, compression=True, subprotocols=["upper.v1"], on_open=opened, on_close=closed)
    var owner = AsyncClient(client^, message)
    var handle = owner.start()
    assert_true(handle.send_text("hel", fin=False))
    assert_true(handle.send_continuation(str_to_bytes("lo")))
    owner.join()
