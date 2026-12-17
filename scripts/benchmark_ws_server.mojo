"""Isolated binary echo server for tcpkali2 measurements."""
from std.collections import Span
from std.sys import argv
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.server import Router, Server, WSConnection


def echo(mut connection: WSConnection, data: Span[Byte, _]) raises:
    if connection.is_text():
        var text = String(from_utf8=data)
        if text == "__stop_benchmark__":
            connection.request_shutdown()
        else:
            connection.send_text(text)
    else:
        connection.send_binary(Bytes(data))


def main() raises:
    var args = argv()
    var workers = Int(args[1]) if len(args) > 1 else 1
    var router = Router()
    router.add[echo]("/")
    router.add[echo]("/ws")
    var server = Server(
        "127.0.0.1", 0, router=router^, worker_count=workers, cpu_affinity=True,
        shutdown_timeout_ms=1000,
    )
    server.bind()
    print("READY", server.port, flush=True)
    server.serve_forever()
