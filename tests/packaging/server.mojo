"""Run an installed-package echo server with graceful callback shutdown."""
from std.collections import Span
from std.sys import argv
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.server import Router, Server, WSConnection


def echo(mut connection: WSConnection, message: Span[Byte, _]) raises:
    if connection.is_text():
        var text = String(from_utf8=message)
        if text == "shutdown":
            connection.request_shutdown()
        else:
            connection.send_text(text)
    else:
        connection.send_binary(Bytes(message))


def main() raises:
    var args = argv()
    var workers = Int(args[1]) if len(args) > 1 else 2
    var router = Router()
    router.add[echo]("/")
    router.add[echo]("/echo")
    var server = Server("127.0.0.1", 0, router=router^, worker_count=workers,
                             close_timeout_ms=300, shutdown_timeout_ms=1000)
    server.bind()
    print("READY", server.port, flush=True)
    server.serve_forever()
